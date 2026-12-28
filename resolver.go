package httpx

import (
	"context"
	"fmt"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/httpx/loadbalance"
	"github.com/oekit/logx"
	errors "github.com/oekit/pkg/errors"
	"github.com/oekit/registry"
	"github.com/oekit/registry/sdbridge"
)

var httpLog = logx.Delegating("httpx")

// isNilInterface 判断接口值是否为 nil（含 typed-nil）：接口恒等判定 v == nil
// 只挡无类型 nil，(*MyImpl)(nil) 装箱进接口后恒为非 nil，守卫被绕过并在首次
// 解引用点懒 panic（#452）。经 reflect 看动态值 Kind+IsNil（仓内 oekit/data、
// oagentkit/llm#312 同款收口）。
func isNilInterface(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// ServiceResolver 服务发现解析器接口。
type ServiceResolver interface {
	// Resolve 解析服务名称，返回可用的 endpoint 列表。
	//
	// 返回值契约（#357，与 nns 的 client/discover.go 契约对齐——「空列表 +
	// nil error 表示当前无可用实例，由调用方决定回落」）：
	//   - 返回 error：**瞬时故障**（注册中心不可用/超时/网络抖动）。httpx 保留
	//     上一份节点快照继续服务（缓存降级），本次刷新不算失败终态；
	//   - 返回空列表 + nil error：**终态**——服务当前确实没有可用实例（缩容
	//     到 0 / 已退役）。httpx 清空节点快照并向上游报「无实例」语义错误
	//     （errors.Is(err, ErrNoInstances)），不再对最后一份（可能已死）的
	//     实例继续拨号。
	//
	// 瞬时抖动**必须**以 error 表达：用空列表表达「暂时拿不到」会被 httpx 当
	// 成终态清空节点集，把一次抖动放大成全量无实例。
	Resolve(ctx context.Context) ([]string, error)
}

// InstanceResolver 是 ServiceResolver 的可选增强接口：提供完整实例视图
// （含权重与元数据）。EndpointManager 检测到 resolver 实现本接口时，
// 实例的权重与 Metadata 贯通到 Selector（加权策略与 WithFilter 生效）；
// 仅实现 ServiceResolver 的 resolver 等权合成（权重 1、无元数据）。
type InstanceResolver interface {
	// ResolveInstances 解析服务名称，返回实例列表。
	//
	// 返回值契约与 ServiceResolver.Resolve 同源（#357）：error = 瞬时故障
	// 保留缓存快照；空列表 + nil error 为终态「当前无可用实例」，清空
	// 快照并上报 ErrNoInstances。
	ResolveInstances(ctx context.Context) ([]registry.Instance, error)
}

// MetadataKeyScheme 是实例协议的元数据键（#90）：注册中心实例经此声明
// 对外协议，取值 "http"/"https"（大小写不敏感）；缺省或取值不认识时
// 回落 "http"（与历史 endpoint 形态一致）。修复前地址硬编码 "http://"，
// https 服务无法经 WithNNS 接入（无论元数据如何都被以明文 http 拨号）。
const MetadataKeyScheme = "scheme"

// instanceScheme 从实例 Metadata 取协议 scheme，缺省/非法回落 "http"。
func instanceScheme(i registry.Instance) string {
	if v := i.Metadata[MetadataKeyScheme]; v != "" {
		switch strings.ToLower(v) {
		case "http", "https":
			return strings.ToLower(v)
		}
		// 其他协议（grpc 等）对 HTTP 客户端不可拨，同样回落 http——
		// 选错协议的实例会以连接错误显式暴露，而不是静默改写地址
	}
	return "http"
}

// SelectorNodes 把注册中心实例切片适配为 Selector 节点（字段闭包映射，
// 地址 scheme 从实例 Metadata 取（键 MetadataKeyScheme），缺省 "http"）。
// 权重经 sdbridge.WeightOrDefault 归一（#266）：正数原值透传，<=0 回填
// registry.DefaultInstanceWeight——与 kitex/hertz convert 消费面同一单源。
// 修复前 raw Weight 直传，weightedSelector 把 <=0 视为 1，同一注册数据
// （权重漏配为 0）混合技术栈下流量分布不一致（kitex/hertz 每实例 10 份、
// httpx 每实例 1 份）。
func SelectorNodes(insts []registry.Instance) []loadbalance.Node {
	return loadbalance.NodesFrom(insts,
		func(i registry.Instance) string { return instanceScheme(i) + "://" + i.Addr() },
		func(i registry.Instance) float64 {
			return sdbridge.WeightOrDefault(i.Weight, registry.DefaultInstanceWeight)
		},
		func(i registry.Instance) map[string]string { return i.Metadata },
		func(i registry.Instance) string { return i.Service },
	)
}

// staleFactor 是缓存快照的 stale 上界系数（#357）：连续刷新失败时快照最多
// 保留 staleFactor × 刷新周期，超过即丢弃——「服务已下线但注册中心持续报错」
// 不再由陈旧节点无限期兜底（此前 cachedNodes 没有任何 TTL/失效机制）。
const staleFactor = 5

// EndpointManager endpoint 管理器：动态刷新节点快照 + 缓存降级，
// 选择经 loadbalance.Selector 完成。
type EndpointManager struct {
	resolver    ServiceResolver
	selector    loadbalance.Selector
	nodes       []loadbalance.Node
	cachedNodes []loadbalance.Node
	// refreshedAt 是当前节点快照的刷新时刻（stale 上界判定用，#357）——
	// 快照的年龄从最近一次**成功**刷新起算，刷新失败不改写它。
	refreshedAt time.Time
	// noInstances 标记最近一次刷新判定为「无可用实例」终态（#357）：
	// 终态下 Pick 返回 ErrNoInstances（可分流），而非泛化的「无候选」。
	noInstances bool
	// staleAfter 是缓存快照的 stale 上界（0 = 不设上界；否则 = staleFactor ×
	// 刷新周期，#357）——连续刷新失败超过该时长即丢弃快照，不让陈旧节点
	// 无限期兜底。
	staleAfter    time.Duration
	mu            sync.RWMutex
	refreshTicker *time.Ticker
	stopRefresh   chan struct{}
	stopOnce      sync.Once
	cancel        context.CancelFunc
	// firstRefreshDone 在首轮异步刷新出结果（成功/空/失败）或 Stop/SetNodes
	// 提前终结时关闭：动态 manager 构造后立即请求时，Pick 在节点仍为空且
	// 首刷未完成时按 ctx 等待，避免首刷 goroutine 尚未调度导致的偶发
	// ErrNoAvailable（#171 后续）。nil 表示无动态刷新（静态/手动 manager）。
	firstRefreshDone chan struct{}
	firstRefreshOnce sync.Once
}

// NewEndpointManager 创建 endpoint 管理器。
// selector 为 nil 时回退 roundrobin；resolver 非空且 refreshInterval > 0 时
// 启动刷新循环。
//
// 构造期校验（#400）：**resolver 非 nil 且 refreshInterval <= 0 直接 panic**——
// 此前静默返回一个没有刷新循环的 manager，动态发现彻底停摆（连首次刷新都
// 不发生），节点恒空、请求全数失败或回落静态端点，且零报错零线索。这与
// WithRefreshInterval 对非正值的构造期拒绝（#276）不同律的缺口只暴露在直调
// 构造器面（Client 路径经 setDynamicResolver 固定 30s、WithRefreshInterval
// 校验正值，不会触达）。本构造器的既有失败形态是 panic（selector 创建失败
// 同口径），非法输入沿用该形态 fail-fast。确实只想静态使用 resolver 注入的
// 初始节点集：传 nil resolver，或经 EndpointManager.SetNodes 手工维护快照。
func NewEndpointManager(resolver ServiceResolver, selector loadbalance.Selector, refreshInterval time.Duration) *EndpointManager {
	// typed-nil 归一为无类型 nil（#452）：接口恒等判定挡不住 (*T)(nil)——
	// typed-nil resolver 会绕过 refreshInterval 校验并启动刷新循环（首刷
	// panic 后循环静默死亡、首刷信号永不开），typed-nil selector 会在首次
	// Pick 上裸 nil-deref。归一口径与无类型 nil 完全一致。
	if isNilInterface(resolver) {
		resolver = nil
	}
	if isNilInterface(selector) {
		selector = nil
	}
	if resolver != nil && refreshInterval <= 0 {
		panic(fmt.Sprintf(
			"httpx: NewEndpointManager: resolver 非 nil 时 refreshInterval 必须为正，got %s——0/负值不会启动刷新循环，动态发现彻底停摆（连首次刷新都不发生）；静态面请传 nil resolver，动态面请传正值或经 WithRefreshInterval 配置",
			refreshInterval))
	}
	if selector == nil {
		var err error
		selector, err = loadbalance.NewSelector(loadbalance.StrategyRoundRobin)
		if err != nil {
			panic("httpx: default selector creation failed: " + err.Error())
		}
	}
	m := &EndpointManager{
		resolver:    resolver,
		selector:    selector,
		stopRefresh: make(chan struct{}),
	}
	// 缓存快照的 stale 上界（#357）：修复前 cachedNodes 没有任何 TTL/失效机制，
	// 「服务已下线但注册中心持续报错」会永远停留在最后一份实例上。
	if refreshInterval > 0 {
		m.staleAfter = staleFactor * refreshInterval
	}

	// 启动动态刷新
	if resolver != nil && refreshInterval > 0 {
		m.firstRefreshDone = make(chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		m.cancel = cancel
		m.refreshTicker = time.NewTicker(refreshInterval)
		async.GoSafe(func() {
			m.refreshLoop(ctx)
		})
	}

	return m
}

// markFirstRefreshDone 关闭首刷完成信号（幂等）：首轮 refreshNodes 已出
// 结果，或 SetNodes/Stop 当前终结了等待语义。
func (m *EndpointManager) markFirstRefreshDone() {
	if m.firstRefreshDone == nil {
		return
	}
	m.firstRefreshOnce.Do(func() { close(m.firstRefreshDone) })
}

// waitFirstRefresh 在首轮异步刷新未完成时按 ctx 等待；无动态刷新（信号
// nil）或已完成后立即返回 nil。ctx 超时/取消返回 ctx.Err()（Pick 据此
// 暴露 DeadlineExceeded/Canceled，而非立刻 ErrNoAvailable）。
func (m *EndpointManager) waitFirstRefresh(ctx context.Context) error {
	ch := m.firstRefreshDone
	if ch == nil {
		return nil
	}
	select {
	case <-ch:
		return nil
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// refreshLoop 刷新循环。
func (m *EndpointManager) refreshLoop(ctx context.Context) {
	// 构造后立即被 Stop（如 option 冲突导致 NewClient 报错的路径）时
	// 不做首次刷新——Stop 已经要求「从现在起不再有副作用」
	select {
	case <-m.stopRefresh:
		m.markFirstRefreshDone()
		return
	case <-ctx.Done():
		m.markFirstRefreshDone()
		return
	default:
	}

	// 立即刷新一次；出结果后广播首刷完成（成功/空/瞬时失败都算已有结论，
	// 后续按节点快照状态返回 ErrNoAvailable/ErrNoInstances）。defer 保证
	// 首刷 panic 也广播完成（#452）：否则刷新循环被 GoSafe recover 后死亡，
	// firstRefreshDone 永不关闭，Pick 退化成等满 ctx 的 deadline exceeded。
	func() {
		defer m.markFirstRefreshDone()
		m.refreshNodes(ctx)
	}()

	for {
		select {
		case <-m.stopRefresh:
			return
		case <-ctx.Done():
			return
		case <-m.refreshTicker.C:
			m.refreshNodes(ctx)
		}
	}
}

// refreshNodes 刷新节点快照：优先走实例视图（权重/元数据贯通），
// 否则字符串端点等权合成。
//
// 两种「拿不到节点」的语义严格区分（#357）：
//   - resolver 返回 error ⇒ **瞬时故障** ⇒ 保留现有快照（缓存降级，行为不变）；
//   - resolver 返回空列表 + nil error ⇒ **终态：服务当前无可用实例**（缩容
//     到 0 / 已退役）⇒ 清空快照并标记无实例终态，让调用方拿到「无实例」语义
//     错误，而不是继续拨最后一份（可能已死）的实例。
//
// 终态必须清空：保留旧快照 = 继续对已死实例拨号 → 连接错误计熔断失败 →
// 熔断打开 → 调用方拿到 ErrCircuitOpen，「服务下线」被伪装成「熔断故障」。
func (m *EndpointManager) refreshNodes(ctx context.Context) {
	if m.resolver == nil {
		return
	}

	var nodes []loadbalance.Node
	if ir, ok := m.resolver.(InstanceResolver); ok {
		insts, err := ir.ResolveInstances(ctx)
		if err != nil {
			if errors.Is(err, ErrNoInstances) {
				m.clearNodes("resolver reported no instances")
				return
			}
			m.keepCachedOnFailure("refresh instances failed", err)
			return
		}
		if len(insts) == 0 {
			m.clearNodes("no instances available")
			return
		}
		nodes = SelectorNodes(insts)
	} else {
		endpoints, err := m.resolver.Resolve(ctx)
		if err != nil {
			if errors.Is(err, ErrNoInstances) {
				m.clearNodes("resolver reported no instances")
				return
			}
			m.keepCachedOnFailure("refresh endpoints failed", err)
			return
		}
		if len(endpoints) == 0 {
			m.clearNodes("no endpoints available")
			return
		}
		nodes = NodesFromEndpoints(endpoints)
	}

	m.mu.Lock()
	m.nodes = nodes
	m.cachedNodes = nodes
	m.refreshedAt = time.Now()
	m.noInstances = false
	m.mu.Unlock()

	httpLog.Debug("refreshed nodes", "count", len(nodes))
}

// clearNodes 清空节点快照并标记「无可用实例」终态（#357）。
//
// 服务缩容到 0 / 退役时必须清空：保留旧快照等于让 httpx 继续对已死实例拨号，
// 连接错误计熔断失败 → 熔断打开 → 调用方拿到 ErrCircuitOpen，「服务下线」
// 被伪装成「熔断故障」，值班分诊方向完全带偏。
func (m *EndpointManager) clearNodes(reason string) {
	m.mu.Lock()
	m.nodes = nil
	m.cachedNodes = nil
	m.noInstances = true
	m.refreshedAt = time.Time{}
	m.mu.Unlock()
	httpLog.Warn("service has no available instances, node snapshot cleared", "reason", reason)
}

// keepCachedOnFailure 刷新失败（瞬时故障）时保留现有快照（缓存降级），
// 快照超龄（stale 上界）则丢弃（#357）。
//
// stale 上界 = staleFactor × 刷新周期：连续刷新失败说明这份快照已不可信，
// 无限期兜底会让「服务已下线但注册中心只报错」永远留在旧节点上。短时抖动
// （未超龄）仍按历史行为缓存兜底，不清空节点集。
func (m *EndpointManager) keepCachedOnFailure(reason string, err error) {
	if m.snapshotStale() {
		m.clearNodes(reason + " and cached snapshot stale")
		return
	}
	httpLog.Warn(reason+", using cached", logx.ErrKey, err)
}

// snapshotStale 判定当前快照是否已超过 stale 上界（无快照/未设上界 ⇒ false）。
func (m *EndpointManager) snapshotStale() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.staleAfter <= 0 || m.refreshedAt.IsZero() {
		return false
	}
	return time.Since(m.refreshedAt) > m.staleAfter
}

// NodesFromEndpoints 把字符串端点列表合成为等权节点（权重 1、无元数据）。
func NodesFromEndpoints(endpoints []string) []loadbalance.Node {
	return loadbalance.NodesFrom(endpoints,
		func(s string) string { return s },
		func(string) float64 { return 1 },
		nil,
		nil,
	)
}

// GetNodes 获取节点快照（优先最新，降级缓存）。
// 返回内部切片的防御性副本（#166）：修复前直接返回 m.nodes/m.cachedNodes，
// 调用方对返回切片做元素赋值即并发改写选择器视图（别名写穿面暴露在导出
// API）。每次调用一次拷贝，节点快照规模有限，热路径影响可忽略。
func (m *EndpointManager) GetNodes() []loadbalance.Node {
	m.mu.RLock()
	nodes := m.nodes
	if len(nodes) == 0 {
		nodes = m.cachedNodes
	}
	m.mu.RUnlock()

	out := make([]loadbalance.Node, len(nodes))
	copy(out, nodes)
	return out
}

// SetNodes 直接设置节点快照。
// 存储前对入参做防御性拷贝（#166）：调用方后续修改入参切片不会写穿管理器
// 视图；WithRefreshInterval 迁移节点（m.SetNodes(old.GetNodes())）时新旧
// manager 也不再共享底层数组。两个内部字段共享同一份拷贝——快照更新一律
// 整体替换（refreshNodes/SetNodes），从不原位改元素，无别名风险。
func (m *EndpointManager) SetNodes(nodes []loadbalance.Node) {
	cp := make([]loadbalance.Node, len(nodes))
	copy(cp, nodes)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nodes = cp
	m.cachedNodes = cp
	// 手工注入的快照是当前可信视图：清掉「无实例」终态标记并重置快照年龄
	// （stale 上界从此刻起算，#357）。
	m.noInstances = false
	m.refreshedAt = time.Now()
	// SetNodes 明确给出视图：终结首刷等待（含 SetNodes(nil) 的既有语义——
	// 后到请求立即得到 ErrNoAvailable，不再挂等异步首刷）。
	m.markFirstRefreshDone()
}

// Pick 选择一个节点地址，返回地址与结果回写句柄（调用结束后以最终
// 错误调用 done；done 为 nil 表示无需回写）。
// key 用于一致性选点类 Selector（httpx 以请求 PATH 为默认键）。
func (m *EndpointManager) Pick(ctx context.Context, key string) (string, loadbalance.DoneFunc, error) {
	nodes := m.GetNodes()
	if len(nodes) == 0 {
		if m.noInstancesState() {
			// 终态：服务当前无可用实例（缩容到 0 / 退役）——语义错误上抛，
			// 不再对最后一份（可能已死）的实例继续拨号（#357）。错误链同时
			// 带上 loadbalance.ErrNoAvailable，既有分流逻辑零改动。
			return "", nil, fmt.Errorf("%w: %w", ErrNoInstances, loadbalance.ErrNoAvailable)
		}
		// 动态 manager 首轮刷新是异步启动的：首刷未完成且节点为空时按
		// 调用方 ctx 等待首刷结果，避免构造后立即请求偶发 ErrNoAvailable。
		// ctx 超时/取消原样返回 ctx.Err()（而非 ErrNoAvailable）。
		if err := m.waitFirstRefresh(ctx); err != nil {
			return "", nil, err
		}
		nodes = m.GetNodes()
		if len(nodes) == 0 {
			if m.noInstancesState() {
				return "", nil, fmt.Errorf("%w: %w", ErrNoInstances, loadbalance.ErrNoAvailable)
			}
			return "", nil, loadbalance.ErrNoAvailable
		}
	}
	n, done, err := m.selector.Select(ctx, nodes, loadbalance.WithKey(key))
	if err != nil {
		return "", nil, err
	}
	return n.Address(), done, nil
}

// noInstancesState 判定当前是否处于「无可用实例」终态（#357）。
func (m *EndpointManager) noInstancesState() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.noInstances
}

// Stop 停止刷新。
func (m *EndpointManager) Stop() {
	m.stopOnce.Do(func() {
		if m.refreshTicker != nil {
			m.refreshTicker.Stop()
		}
		if m.cancel != nil {
			m.cancel()
		}
		close(m.stopRefresh)
		// Stop 后不再等待首刷（终态）：唤醒可能挂在首刷信号上的 Pick，
		// 按当前快照给出结果而非永久阻塞。
		m.markFirstRefreshDone()
	})
}

// NNSClient NNS 客户端接口，与顶层 nns.NNSClient.GetInstances 签名一致。
type NNSClient interface {
	GetInstances(ctx context.Context, serviceName string) ([]registry.Instance, error)
}

// NNSResolver NNS 服务发现解析器（实现 ServiceResolver 与 InstanceResolver）。
type NNSResolver struct {
	serviceName string
	nnsClient   NNSClient
}

// NewNNSResolver 创建 NNS 解析器。
//
// nnsClient 为 nil 时构造期 panic（#163，对齐 hertz/nns NewRegistry 的
// "requires non-nil client" 口径）：nil 客户端放过去的话，故障点在首个
// 刷新 tick 的 GetInstances——async.GoSafe 只 recover 不重启，刷新循环
// 当场静默死亡，EndpointManager 节点恒空、全部请求静默回落 baseURL 或
// 报无节点，且无任何「刷新已停」的信号。构造期 fail-fast 让配置错误
// 启动即暴露。经 WithNNS 使用时构造错误走 NewClient 的 error 返回
// （见 WithNNS），不升级为进程死亡。
//
// # 构造器形态钉注（#400）
//
// 本构造器是 **panic 形态**（历史 API，保持签名不动）：非法输入直接 panic
// 而非返回 error。仓内形态地图：error 形态 = NewClient（并列 MustNewClient）、
// NewSelector/NewConsistentHashSelector；panic 形态 = 本构造器、
// NewPriorityQueue、NewEndpointManager（selector 回退创建失败）。新调用方
// 需要可判错形态时经 option 路径（WithNNS）使用。
func NewNNSResolver(serviceName string, nnsClient NNSClient) *NNSResolver {
	if isNilInterface(nnsClient) {
		panic("httpx: NewNNSResolver requires non-nil nnsClient")
	}
	return &NNSResolver{
		serviceName: serviceName,
		nnsClient:   nnsClient,
	}
}

// ResolveInstances 解析服务名称，返回实例列表（地址 scheme 从实例
// Metadata 取，键 MetadataKeyScheme，缺省 "http"，#90）。
// 透传 context 到 NNS，保留超时和 trace_id 语义。
func (r *NNSResolver) ResolveInstances(ctx context.Context) ([]registry.Instance, error) {
	instances, err := r.nnsClient.GetInstances(ctx, r.serviceName)
	if err != nil {
		return nil, errors.Wrapf(err, "nns resolve %s", r.serviceName)
	}
	if len(instances) == 0 {
		// 空列表 + nil error = 「当前无可用实例」（nns 契约，见
		// nns/client/discover.go：空列表 + nil error 表示当前无可用实例，
		// 由调用方决定回落）——这是**终态**（服务缩容到 0 / 已退役），不是故障。
		// 修复前此处把空列表翻成 error，EndpointManager 无法区分终态与瞬时
		// 故障（两者都走「保留缓存」），缩容到 0 永不传播（#357）。
		return []registry.Instance{}, nil
	}
	return instances, nil
}

// Resolve 解析服务名称，返回地址列表（丢弃权重与元数据；地址 scheme 从
// 实例 Metadata 取，缺省 "http"，#90）。
//
// 返回值契约与 ResolveInstances 一致（#357）：error = 瞬时故障（httpx 保留
// 缓存快照）；空列表 + nil error = 终态「当前无可用实例」（httpx 清空快照
// 并上报 ErrNoInstances）。
func (r *NNSResolver) Resolve(ctx context.Context) ([]string, error) {
	instances, err := r.ResolveInstances(ctx)
	if err != nil {
		return nil, err
	}
	endpoints := make([]string, len(instances))
	for i, inst := range instances {
		endpoints[i] = instanceScheme(inst) + "://" + net.JoinHostPort(inst.IP, strconv.Itoa(inst.Port))
	}
	return endpoints, nil
}

// StaticResolver 静态 endpoint 解析器。
type StaticResolver struct {
	endpoints []string
}

// NewStaticResolver 创建静态解析器。
func NewStaticResolver(endpoints []string) *StaticResolver {
	return &StaticResolver{endpoints: endpoints}
}

// Resolve 返回静态配置的 endpoint 列表。
func (r *StaticResolver) Resolve(ctx context.Context) ([]string, error) {
	if len(r.endpoints) == 0 {
		return nil, errors.New("static resolver: no endpoints configured")
	}
	return r.endpoints, nil
}

// Priority 请求优先级。
type Priority int

const (
	PriorityLow    Priority = 0
	PriorityNormal Priority = 1
	PriorityHigh   Priority = 2
)

// PriorityQueue 分级准入控制队列。
//
// 注意语义：这是分级准入控制而非严格优先级队列——high/normal/low 三级
// 各自独立计数（同级 FIFO），不保证跨级抢占；高优先级请求不会抢占已获准的
// 低优先级请求，仅在自身级别容量内准入。未知优先级按 [PriorityNormal] 处理。
type PriorityQueue struct {
	high   chan struct{}
	normal chan struct{}
	low    chan struct{}
}

// NewPriorityQueue 创建优先级队列。
//
// capacity 是每级（high/normal/low）的准入容量，必须 >= 1（#88）：
//   - capacity == 0（配置值缺省的典型形态）会得到无缓冲 channel——
//     Acquire 的发送必须等 Release 接收，首个请求即死锁，所有请求卡在
//     Acquire 直到 ctx 超时/取消，症状是客户端全量超时，极难定位；
//   - capacity < 0 直接 panic（make 的运行期 panic，无原因说明）。
//
// 非法值在构造期 panic 并指明原因，不等到运行期静默阻塞。
//
// # 构造器形态钉注（#400）
//
// 本构造器是 **panic 形态**（历史 API，保持签名不动）：非法输入直接 panic
// 而非返回 error。仓内形态地图：error 形态 = NewClient（并列 MustNewClient）、
// NewSelector/NewConsistentHashSelector；panic 形态 = 本构造器、
// NewNNSResolver、NewEndpointManager（selector 回退创建失败）。
func NewPriorityQueue(capacity int) *PriorityQueue {
	if capacity < 1 {
		panic(fmt.Sprintf("httpx: NewPriorityQueue capacity must be >= 1, got %d（WithPriorityQueue 配置缺省/为零时请显式传 1）", capacity))
	}
	return &PriorityQueue{
		high:   make(chan struct{}, capacity),
		normal: make(chan struct{}, capacity),
		low:    make(chan struct{}, capacity),
	}
}

// Acquire 获取许可（按优先级）。
func (q *PriorityQueue) Acquire(ctx context.Context, priority Priority) bool {
	switch priority {
	case PriorityHigh:
		select {
		case q.high <- struct{}{}:
			return true
		case <-ctx.Done():
			return false
		}
	case PriorityNormal:
		select {
		case q.normal <- struct{}{}:
			return true
		case <-ctx.Done():
			return false
		}
	case PriorityLow:
		select {
		case q.low <- struct{}{}:
			return true
		case <-ctx.Done():
			return false
		}
	default:
		return q.Acquire(ctx, PriorityNormal)
	}
}

// Release 释放许可。
//
// priority 必须与 Acquire 时一致；未知优先级按 [PriorityNormal] 释放
// （与 Acquire 的 default 分支对齐），避免静默泄漏许可。
func (q *PriorityQueue) Release(priority Priority) {
	switch priority {
	case PriorityHigh:
		<-q.high
	case PriorityLow:
		<-q.low
	default:
		<-q.normal
	}
}

// Len 返回队列长度。
func (q *PriorityQueue) Len() int {
	return len(q.high) + len(q.normal) + len(q.low)
}
