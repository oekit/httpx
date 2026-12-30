package httpx

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	hertzerrors "github.com/cloudwego/hertz/pkg/common/errors"
	"github.com/cloudwego/hertz/pkg/protocol"
	"github.com/oekit/concurrency/async"
	"github.com/oekit/httpx/codec"
	"github.com/oekit/httpx/loadbalance"
	errors "github.com/oekit/pkg/errors"
	"github.com/oekit/pkg/stringx"
)

// GetJSON 发送 GET 请求并将响应反序列化到 out。
// 2xx 空响应体（204/Content-Length: 0）不触发反序列化，out 保持零值（#237）。
func (c *Client) GetJSON(ctx context.Context, path string, out any) error {
	return c.DoJSON(ctx, http.MethodGet, path, nil, out)
}

// PostJSON 发送 POST 请求。
func (c *Client) PostJSON(ctx context.Context, path string, body any, out any) error {
	return c.DoJSON(ctx, http.MethodPost, path, body, out)
}

// DoJSON 使用指定的 HTTP 方法发送 JSON 请求（等价 DoCodec(codec.DefaultName, ...)）。
func (c *Client) DoJSON(ctx context.Context, method, path string, body any, out any) error {
	return c.DoCodec(ctx, codec.DefaultName, method, path, body, out)
}

// guardPriority 获取分级准入许可（请求骨架第一环，#159 收敛单源）。
// 队列满且 ctx 取消/超时时返回错误（文案与各入口历史实现逐字节一致）；
// 成功时调用方必须 defer c.releasePriority(priority)。
func (c *Client) guardPriority(ctx context.Context) (Priority, error) {
	if c.priorityQueue == nil {
		return PriorityNormal, nil
	}
	priority := GetPriority(ctx)
	if !c.priorityQueue.Acquire(ctx, priority) {
		// #165：可分流哨兵 ErrPriorityUnavailable + ctx 取消原因一并 %w
		// （Acquire 仅在 ctx.Done 时返回 false——队列满会阻塞等待至取消），
		// errors.Is(err, ErrPriorityUnavailable) / errors.Is(err, context.Canceled)
		// 均可判定。文案前缀与历史逐字节一致（等价性基线见 exec_skeleton_test.go）。
		return PriorityNormal, fmt.Errorf("%s: %w (%w)", c.service, ErrPriorityUnavailable, ctx.Err())
	}
	return priority, nil
}

// releasePriority 释放 guardPriority 获取的许可（未配置队列时空操作）。
func (c *Client) releasePriority(priority Priority) {
	if c.priorityQueue != nil {
		c.priorityQueue.Release(priority)
	}
}

// doWithLBDone 执行传输层 Do 并回写负载均衡结果（#159/#162 收敛单源）：
// DoneInfo 以传输层最终错误回写（成功为 nil，Err 非 nil 即 P2C 摘除信号）；
// 传输层失败按 failVerb 包装——"request failed"/"upload failed" 各入口
// 历史文案保持不变。
//
// 调用方取消（context.Canceled，含包装链）与熔断拒绝（ErrCircuitOpen，
// 请求在 Send 之前被短路、节点零触达）按调用方侧错误回写
// DoneInfo{Err:nil, CallerFault:true}：都不是节点故障（Err nil 不触发
// p2c 1s 惩罚），且请求未完成/未触达的耗时不是节点延迟样本（CallerFault
// 让自适应选择器跳过 EWMA 采样）。错误本身仍原样返回调用方。
func (c *Client) doWithLBDone(ctx context.Context, req *protocol.Request, resp *protocol.Response, lbDone loadbalance.DoneFunc, failVerb string) error {
	err := c.doWithContext(ctx, req, resp)
	if err == nil {
		// #459：hertz 对 SSE（Content-Type: text/event-stream 且无
		// Content-Length）与显式 ResponseBodyStream 走 BodyStream 分支，该
		// 分支上 MaxResponseBodySize 超限不报错（hertz 只缓冲到上限后交给流
		// 继续读），此后 resp.Body() 会把流全量读进内存、绕开上限——这里按
		// 同一上限有界读尽。非流式响应由 hertz ReadRespBody 按上限截停。
		// #465：排水阶段同样受 ctx 取消/截止与上限约束（取消/超限即断连）。
		err = c.drainRespBodyStream(ctx, resp)
	}
	if err != nil && errors.Is(err, hertzerrors.ErrBodyTooLarge) {
		// hertz 的 ErrBodyTooLarge 统一映射为本仓哨兵（#459）：调用方只需
		// errors.Is(err, ErrRespBodyTooLarge) 判定，不依赖 hertz 内部哨兵。
		err = c.respBodyTooLargeErr()
	}
	if lbDone != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, ErrCircuitOpen) {
			lbDone(ctx, loadbalance.DoneInfo{Err: nil, CallerFault: true})
		} else {
			lbDone(ctx, loadbalance.DoneInfo{Err: err})
		}
	}
	if err != nil {
		return errors.Wrapf(err, "%s: %s", c.service, failVerb)
	}
	return nil
}

// respBodyTooLargeErr 构造携带上限字节数的 [ErrRespBodyTooLarge] 包装错误
// （#459）：errors.Is(err, ErrRespBodyTooLarge) 可判定。
func (c *Client) respBodyTooLargeErr() error {
	return fmt.Errorf("%w: %s: 响应体超过上限 %d 字节（WithMaxRespBodySize 调整上限，确需无界经 WithUnboundedRespBody 显式开启）",
		ErrRespBodyTooLarge, c.service, c.maxRespBodySize)
}

// bodyStreamForceCloser 是 hertz 流式响应体（clientRespStream）的立即断连
// 能力：ForceClose 关闭底层连接并让阻塞中的 Read 立刻返回。与之相对的
// io.Closer/CloseBodyStream 走 ReleaseBodyStream → skipRest 优雅跳余，对
// 无限 chunked/永不关闭的服务端无界（#465）。
type bodyStreamForceCloser interface {
	ForceClose() error
}

// forceCloseBodyStream 立即断开流式响应的底层连接（幂等）。非 hertz 流
// （无 ForceClose 方法）为 no-op，关闭仍由 CloseBodyStream 兜底。
func (c *Client) forceCloseBodyStream(stream io.Reader) {
	if fc, ok := stream.(bodyStreamForceCloser); ok {
		// 断连目的是唤醒阻塞 Read；连接已关闭/不可用属正常路径，主错误按
		// ctx 取消/超限优先级在 finishDrainStream 返回。
		if err := fc.ForceClose(); err != nil {
			// 断连错误无可采取动作：主错误按 finishDrainStream 的 ctx/超限优先级返回。
			return
		}
	}
}

// ctxReader 在每次 Read 前检查 ctx：读循环即使数据持续到达（trickle SSE）
// 也能在取消/截止后立刻退出（#465）。
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (cr ctxReader) Read(p []byte) (int, error) {
	if err := cr.ctx.Err(); err != nil {
		return 0, err
	}
	return cr.r.Read(p)
}

// streamDrainOutcome 是一次流式响应体排水的原始结果（关闭与错误归一在
// finishDrainStream 统一处理）。
type streamDrainOutcome struct {
	raw      []byte
	readErr  error
	overflow bool
}

// readStreamBody 按上限（maxRespBodySize <= 0 为无界档）读尽流并经
// ctxReader 让取消/截止在读循环内即时生效。
func (c *Client) readStreamBody(ctx context.Context, stream io.Reader) streamDrainOutcome {
	r := ctxReader{ctx: ctx, r: stream}
	max := c.maxRespBodySize
	if max <= 0 {
		raw, err := io.ReadAll(r)
		if err != nil {
			return streamDrainOutcome{readErr: err}
		}
		return streamDrainOutcome{raw: raw}
	}
	raw, err := io.ReadAll(io.LimitReader(r, int64(max)+1))
	if err != nil {
		return streamDrainOutcome{readErr: err}
	}
	if len(raw) > max {
		return streamDrainOutcome{overflow: true}
	}
	return streamDrainOutcome{raw: raw}
}

// drainRespBodyStream 把流式响应体（resp.IsBodyStream()）按 maxRespBodySize
// 有界读尽并回填为普通内存响应体（#459）；非流式响应是 hertz ReadRespBody
// 已按同一上限截停（超限 ErrBodyTooLarge），此处 no-op。
//
// #465：排水阶段同样受 ctx 取消/截止约束——可取消 ctx 下读循环经 ctxReader
// 逐步检查，阻塞 Read 由 ForceClose 断连唤醒；超限时不走优雅跳余（skipRest
// 对无限 chunked 流无界），直接断连并返回 ErrRespBodyTooLarge。
func (c *Client) drainRespBodyStream(ctx context.Context, resp *protocol.Response) error {
	if resp == nil || !resp.IsBodyStream() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	stream := resp.BodyStream()
	if ctx.Done() == nil {
		return c.finishDrainStream(ctx, resp, stream, c.readStreamBody(ctx, stream), false)
	}
	var out streamDrainOutcome
	done := make(chan error, 1)
	async.GoSafeWithErrChannel(done, func() error {
		out = c.readStreamBody(ctx, stream)
		return nil
	})
	select {
	case err := <-done:
		if err != nil {
			// GoSafe 把读 goroutine 的 panic 收编为 PanicError：显式上抛。
			cerr := resp.CloseBodyStream()
			if cerr != nil {
				return errors.Wrapf(err, "%s: drain response body stream: close: %v", c.service, cerr)
			}
			return errors.Wrapf(err, "%s: drain response body stream", c.service)
		}
		return c.finishDrainStream(ctx, resp, stream, out, false)
	case <-ctx.Done():
		// 读仍阻塞（或即将退出）：先断连唤醒 Read，再等读 goroutine 收尾，
		// 最后由本路径独占 CloseBodyStream（避免与 Read 并发，hertz 契约）。
		c.forceCloseBodyStream(stream)
		<-done
		return c.finishDrainStream(ctx, resp, stream, out, true)
	}
}

// finishDrainStream 统一处理排水后的关闭与错误优先级（#465）：
//   - ctx 取消/截止、超限：先 ForceClose 断连再 CloseBodyStream——否则优雅
//     跳余（skipRest）对无限 chunked 流无界，ErrRespBodyTooLarge/ctx 错误
//     会被无限推迟；
//   - 错误优先级：ctx 取消/截止 > ErrRespBodyTooLarge > 读错误 > 关闭错误；
//   - 成功后回填普通内存响应体（#459 语义不变）。
func (c *Client) finishDrainStream(ctx context.Context, resp *protocol.Response, stream io.Reader, out streamDrainOutcome, canceled bool) error {
	ctxErr := ctx.Err()
	abortedByCtx := canceled || (out.readErr != nil && ctxErr != nil)
	if abortedByCtx || out.overflow {
		// ForceClose 幂等：ctx.Done 分支已调用过一次，这里重复调用无副作用。
		c.forceCloseBodyStream(stream)
	}
	cerr := resp.CloseBodyStream()
	switch {
	case abortedByCtx:
		if ctxErr == nil {
			ctxErr = context.Canceled
		}
		if cerr != nil {
			return fmt.Errorf("%w（%s: close response body stream: %v）", ctxErr, c.service, cerr)
		}
		return ctxErr
	case out.overflow:
		if cerr != nil {
			return errors.Wrapf(c.respBodyTooLargeErr(), "%s: close response body stream: %v", c.service, cerr)
		}
		return c.respBodyTooLargeErr()
	case out.readErr != nil:
		return errors.Wrapf(out.readErr, "%s: read response body stream", c.service)
	case cerr != nil:
		return errors.Wrapf(cerr, "%s: close response body stream", c.service)
	}
	resp.Header.SetContentLength(len(out.raw))
	resp.SetBody(out.raw)
	return nil
}

// doWithContext 在传输层执行请求并让 ctx 的截止/取消对在途请求生效（#421）。
//
// hertz v0.10.6 只在重试循环顶部检查 ctx.Done，拨号/写/读各阶段只认
// DialTimeout/ReadTimeout/WriteTimeout（RequestTimeout 仅由 DoDeadline/
// DoTimeout 设置），ctx.Deadline 从不进入各阶段预算——请求一旦发出，
// ctx 到期/取消对在途 I/O 零作用，WithStream（读超时=0）下调用方可被
// 无限挂住。修复：
//   - 有 deadline 时走 hertz 的 DoDeadline（RequestTimeout 映射进
//     calcTimeout），让底层 I/O 预算也按 ctx deadline 收敛；
//   - 可取消 ctx（ctx.Done() != nil）在独立 goroutine 执行请求，主路径
//     select ctx.Done 即刻返回 ctx.Err()，不再等固定 dial/read/write 超时。
//
// 注意：ctx 取消后后台 goroutine 仍会持有本次请求对象直至传输层自然收尾
// （有 deadline 时由 RequestTimeout 封顶；无 deadline 的纯取消由客户端
// 配置的 dial/read/write 超时封顶），因此调用方（exec/RoundTrip）不得把
// req/resp 放回对象池——改为每请求独立分配，避免 use-after-release。
func (c *Client) doWithContext(ctx context.Context, req *protocol.Request, resp *protocol.Response) error {
	if ctx == nil {
		return c.client.Do(context.Background(), req, resp)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if ctx.Done() == nil {
		return c.client.Do(ctx, req, resp)
	}
	done := make(chan error, 1)
	async.GoSafeWithErrChannel(done, func() error {
		if deadline, ok := ctx.Deadline(); ok {
			return c.client.DoDeadline(ctx, req, resp, deadline)
		}
		return c.client.Do(ctx, req, resp)
	})
	select {
	case err := <-done:
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if err != nil {
			if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
				return context.DeadlineExceeded
			}
		}
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// exec 是 DoCodec/DoRaw/DoDetail/UploadFile/UploadBytes 五个封装方法共用
// 的请求执行骨架（#159 收敛单源）：分级准入守卫 → 寻址 → 协议对象获取/
// 释放 → 鉴权 → 请求体装载 → 传输（lbDone 回写）→ 响应处理。五个方法
// 收敛为薄封装，错误文案与外部行为保持历史逐字节等价
// （等价性回归基线见 exec_skeleton_test.go）。
//
// 参数约定：
//   - action：ServiceError.Action 文案（"GET /path" / "UPLOAD /path"）；
//   - failVerb：传输层失败的错误动词（"request failed"/"upload failed"）；
//   - buildBody：在准入守卫通过之后构建请求体（返回 data 与 Content-Type），
//     nil 或返回 (nil, "", nil) 表示不装载 body；错误即短路返回、不触网；
//   - out/cd 透传 handleResponse；两者均为 nil 时（DoRaw/DoDetail 形态）
//     返回值携带状态码与原始响应体——错误路径也带（DoDetail 语义），
//     DoRaw 在薄封装层按历史语义丢弃。
func (c *Client) exec(ctx context.Context, method, path, action, failVerb string, buildBody func() (data []byte, contentType string, err error), out any, cd codec.Codec) (int, []byte, error) {
	priority, err := c.guardPriority(ctx)
	if err != nil {
		// #356：准入拒绝发生在进链之前（连 base 中间件都没进），请求级指标
		// 完全没有样本 ⇒ 准入风暴期间请求面全盲。显式补一个可区分的数据点
		// （status_code 取准入拒绝哨兵）。
		c.recordRequestRejected(method, StatusCodeRejectedPriority)
		return 0, nil, err
	}
	defer c.releasePriority(priority)

	fullURL, lbDone, rerr := c.resolveEndpoint(ctx, path)
	if rerr != nil {
		return 0, nil, rerr
	}

	// 每请求独立分配（不入池）：ctx 取消后 doWithContext 的后台 goroutine
	// 可能仍在收尾，池化释放会与之产生 use-after-release（#421）。
	req, resp := &protocol.Request{}, &protocol.Response{}

	req.SetMethod(method)
	req.SetRequestURI(fullURL)
	c.applyAuth(req)

	if buildBody != nil {
		data, contentType, berr := buildBody()
		if berr != nil {
			// #204：选点已发生，回写句柄不得丢弃——buildBody 失败（参数序列化/
			// 校验错误）同样必须回写，否则依赖 DoneFunc 的 Selector
			// （一致性选点、失败节点计数、健康度衰减）拿不到该次结果，且此
			// 路径可随同一请求重试反复触发、反馈缺口非单次噪声。契约见
			// resolveEndpoint godoc：done 需在请求最终结果确定后调用。
			//
			// #355：错误归属修正——buildBody 失败是**调用方侧的本地错误**
			// （JSON 序列化失败、os.ReadFile 读不到本地文件），节点零触达，
			// 不是节点故障：此前以非 nil 的 Err 回写，p2c 对「碰巧被选中的节点」
			// 记 1s EWMA 惩罚，一串坏请求把 LB 统计打脏，p2c 的「慢节点撬流」
			// 信号被假惩罚淹没。与 nns-endpoint #124 确立的红线一致：「调用方错误
			// 不得惩罚碰巧被选中的节点」（该仓以 nodeFaultErr 归一为 nil）。
			//
			// 归属归一为「非节点故障」（Err: nil），同时标记 CallerFault：
			// 自适应选择器据此不采样——请求没发出去，「耗时 ≈ 0」不是节点的
			// 延迟样本（否则等于把节点标成「极快」，流量反而往它身上赶）。
			// 句柄仍须闭合（#204 契约不变）。
			if lbDone != nil {
				lbDone(ctx, loadbalance.DoneInfo{Err: nil, CallerFault: true})
			}
			return 0, nil, berr
		}
		if data != nil || contentType != "" {
			req.SetBody(data)
			req.Header.SetContentTypeBytes([]byte(contentType))
		}
	}

	if err := c.doWithLBDone(ctx, req, resp, lbDone, failVerb); err != nil {
		return 0, nil, err
	}

	status := resp.StatusCode()
	var raw []byte
	if out == nil && cd == nil {
		raw = append([]byte(nil), resp.Body()...)
	}
	return status, raw, c.handleResponse(resp, action, out, cd)
}

// marshalJSONBody 构建 DoRaw/DoDetail 共用的 JSON 请求体装载器（body 为
// nil 时返回无 body 形态）。错误文案 "marshal body" 保持历史不变。
func marshalJSONBody(c *Client, body any) func() ([]byte, string, error) {
	return func() ([]byte, string, error) {
		if body == nil {
			return nil, "", nil
		}
		data, err := json.Marshal(body)
		if err != nil {
			return nil, "", errors.Wrapf(err, "%s: marshal body", c.service)
		}
		return data, "application/json", nil
	}
}

// DoCodec 使用指定编解码器发送请求：body 经 codec.Marshal 序列化并设置
// 对应 Content-Type；响应按其 Content-Type 反查 codec 反序列化到 out
// （查不到回退请求 codec）。codecName 未注册时返回 error 而非 panic（#114，
// 与 #83「失败显式返回、不升级为进程死亡」同族契约）：codec 名常来自配置，
// Must 语义只保留给显式调用 codec.MustGetCodec 的场景。
//
// 2xx 且响应体为空（204 No Content、200 + Content-Length: 0、DELETE 的空成功
// 响应）不触发反序列化、按成功返回，out 保持调用方传入的零值（#237）——
// 「有内容才解」是本方法对 out 的承诺，修复前是「2xx 且 out 非 nil 就解」，
// 空体成功被包装成 unmarshal 错误返回。
func (c *Client) DoCodec(ctx context.Context, codecName, method, path string, body any, out any) error {
	cd := codec.GetCodec(codecName)
	if cd == nil {
		// #165：可分流哨兵 ErrUnknownCodec（%w），errors.Is 单源判定，
		// 文案与历史逐字节一致。
		return fmt.Errorf("%s: %w %q", c.service, ErrUnknownCodec, codecName)
	}
	_, _, err := c.exec(ctx, method, path, method+" "+path, "request failed",
		func() ([]byte, string, error) {
			if body == nil {
				return nil, "", nil
			}
			data, err := cd.Marshal(body)
			if err != nil {
				return nil, "", errors.Wrapf(err, "%s: marshal body", c.service)
			}
			return data, cd.ContentType(), nil
		}, out, cd)
	return err
}

// DoRaw 使用指定的 HTTP 方法发送 JSON 请求，返回原始响应字节数据。
// 与 DoDetail 的语义差异（等价性基线钉住，不得合并）：非 2xx 时返回
// nil body + *ServiceError，仅成功时返回 body。
func (c *Client) DoRaw(ctx context.Context, method, path string, body any) ([]byte, error) {
	_, raw, err := c.exec(ctx, method, path, method+" "+path, "request failed",
		marshalJSONBody(c, body), nil, nil)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

// DoDetail 使用指定的 HTTP 方法发送请求，返回状态码与原始响应体。
// 与 DoJSON/DoRaw 不同：2xx 也返回原始 body（DoJSON 只把 body 解到 out，
// DoRaw 仅在成功时返回 body），非 2xx 同时返回 status、body 与
// *ServiceError，调用方可自行判定如何处理响应内容。
// 传输层失败时 status 为 0、body 为 nil。
func (c *Client) DoDetail(ctx context.Context, method, path string, body any) (int, []byte, error) {
	return c.exec(ctx, method, path, method+" "+path, "request failed",
		marshalJSONBody(c, body), nil, nil)
}

// UploadFile 上传本地文件 (multipart/form-data)：读取 filePath 全部内容
// 作为文件 part（filename 取 filepath.Base(filePath)——不带本地目录，
// 避免泄漏服务器目录结构），额外表单字段经 extraFields 透传（#86，重报 #102）。
// 内存中的字节用 UploadBytes。
func (c *Client) UploadFile(ctx context.Context, path, filePath, fieldName string, extraFields map[string]string, out any) error {
	_, _, err := c.exec(ctx, http.MethodPost, path, "UPLOAD "+path, "upload failed",
		func() ([]byte, string, error) {
			// 修复前（#86，重报 #102）本方法把 filePath 直接当 filename 传给 multipart 构造
			// 且 data 恒为 nil——上传请求成功发出但文件 part 内容恒为空（空文件），
			// 且 part filename 是完整本地路径（泄漏服务器目录结构）。
			data, err := os.ReadFile(filePath)
			if err != nil {
				return nil, "", errors.Wrapf(err, "%s: read upload file", c.service)
			}
			body, contentType, err := buildMultipartFileBytes(fieldName, filepath.Base(filePath), data, extraFields)
			if err != nil {
				return nil, "", errors.Wrapf(err, "%s: build multipart", c.service)
			}
			return body, contentType, nil
		}, out, nil)
	return err
}

// UploadBytes 上传字节数据 (multipart/form-data)。
func (c *Client) UploadBytes(ctx context.Context, path string, data []byte, fieldName, fileName string, extraFields map[string]string, out any) error {
	_, _, err := c.exec(ctx, http.MethodPost, path, "UPLOAD "+path, "upload failed",
		func() ([]byte, string, error) {
			body, contentType, err := buildMultipartFileBytes(fieldName, fileName, data, extraFields)
			if err != nil {
				return nil, "", errors.Wrapf(err, "%s: build multipart", c.service)
			}
			return body, contentType, nil
		}, out, nil)
	return err
}

func (c *Client) applyAuth(req *protocol.Request) {
	if c.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	} else if c.basicUser != "" {
		cred := base64.StdEncoding.EncodeToString([]byte(c.basicUser + ":" + c.basicPass))
		req.Header.Set("Authorization", "Basic "+cred)
	}
}

// handleResponse 校验响应状态码并反序列化输出。
// cd 非 nil 时按其 Content-Type 优先协商（响应头反查，查不到回退 cd）；
// cd 为 nil 时按 encoding/json 直接解析（历史行为，Upload/DoRaw 路径）。
//
// 2xx 且响应体为空（#237）：不触发反序列化、直接按成功返回——204 No Content、
// 200 + Content-Length: 0、DELETE/PUT 的空成功响应都是标准成功形态，修复前
// 无条件 json.Unmarshal([]byte{}, out) 返回 "unexpected end of JSON input"，
// 把**成功的请求**系统性误报成失败（调用方只能逐处改 out=nil 或换 DoDetail
// 绕开）。此时 out 保持调用方传入的零值。
func (c *Client) handleResponse(resp *protocol.Response, action string, out any, cd codec.Codec) error {
	code := resp.StatusCode()
	if code >= 200 && code < 300 {
		if out != nil && len(resp.Body()) > 0 {
			var decodeErr error
			switch {
			case cd != nil:
				decoder := responseCodec(resp, cd)
				decodeErr = decoder.Unmarshal(resp.Body(), out)
			default:
				decodeErr = json.Unmarshal(resp.Body(), out)
			}
			if decodeErr != nil {
				return errors.Wrapf(decodeErr, "%s: unmarshal response", c.service)
			}
		}
		return nil
	}
	// 错误体摘要按 rune 边界截断（#253）：此前 msg[:500] 按字节下刀，中文
	// /emoji 等多字节 UTF-8 错误体恰好在第 500 字节被腰斩——半个字符落进
	// ServiceError.Message 成为非法 UTF-8，下游 JSON 序列化/日志采集再编码
	// 即乱码。stringx.FirstN 按字符边界截断；不传省略号——错误摘要要的是
	// 原文前缀，不要装饰。
	msg := stringx.FirstN(string(resp.Body()), 500)
	return &ServiceError{
		Service: c.service,
		Action:  action,
		Code:    code,
		Message: msg,
	}
}

// responseCodec 按响应 Content-Type 反查 codec（截断 "; charset" 后缀），
// 未注册时回退请求 codec。
func responseCodec(resp *protocol.Response, fallback codec.Codec) codec.Codec {
	ct := resp.Header.Get("Content-Type")
	if i := strings.IndexByte(ct, ';'); i >= 0 {
		ct = ct[:i]
	}
	ct = strings.TrimSpace(strings.ToLower(strings.TrimPrefix(ct, "application/")))
	if ct == "" {
		return fallback
	}
	if c := codec.GetCodec(ct); c != nil {
		return c
	}
	// 常见全名兜底（codec 注册名可能为完整 content-type）
	if c := codec.GetCodec("application/" + ct); c != nil {
		return c
	}
	return fallback
}

func buildMultipartFileBytes(fieldName, fileName string, data []byte, extraFields map[string]string) ([]byte, string, error) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)

	part, err := w.CreateFormFile(fieldName, fileName)
	if err != nil {
		return nil, "", err
	}
	if data != nil {
		if _, err := part.Write(data); err != nil {
			return nil, "", err
		}
	}

	for k, v := range extraFields {
		if err := w.WriteField(k, v); err != nil {
			return nil, "", err
		}
	}
	if err := w.Close(); err != nil {
		return nil, "", err
	}
	return buf.Bytes(), w.FormDataContentType(), nil
}
