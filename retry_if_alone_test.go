package httpx

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/app/client"
	hertzretry "github.com/cloudwego/hertz/pkg/app/client/retry"
	"github.com/cloudwego/hertz/pkg/protocol"
	"github.com/oekit/logx"
)

// retryWarnCapture 实现 logx.Logger：把 Warn 记录进内存供断言（#476 构造期
// 告警）。未覆盖的方法继承 logx.Nop()；With*/SetLevel 返回自身，保证
// logx.Delegating 的解析链仍落回本捕获器。
type retryWarnCapture struct {
	logx.Logger // Nop 基底
	mu          sync.Mutex
	lines       []string
}

func (c *retryWarnCapture) Warn(msg string, kv ...any) { c.record("WARN", msg, kv) }

func (c *retryWarnCapture) record(level, msg string, kv []any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lines = append(c.lines, level+" "+msg+" "+fmt.Sprint(kv...))
}

func (c *retryWarnCapture) WithAttrs(...logx.Attr) logx.Logger { return c }
func (c *retryWarnCapture) WithGroup(string) logx.Logger       { return c }
func (c *retryWarnCapture) WithService(string) logx.Logger     { return c }
func (c *retryWarnCapture) WithCtx(context.Context) logx.Logger {
	return c
}

func (c *retryWarnCapture) contains(substr string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, l := range c.lines {
		if strings.Contains(l, substr) {
			return true
		}
	}
	return false
}

func (c *retryWarnCapture) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.lines...)
}

// captureRetryWarnLogs 把进程默认 logger 换成捕获器，测试结束自动还原。
func captureRetryWarnLogs(t *testing.T) *retryWarnCapture {
	t.Helper()
	c := &retryWarnCapture{Logger: logx.Nop()}
	prev := logx.Default()
	logx.SetDefault(c)
	t.Cleanup(func() { logx.SetDefault(prev) })
	return c
}

// TestWithRetryIfFunc_AloneWarnsNoRetry 回归（#476）：WithRetryIfFunc 单独使用
// （未配 WithRetryConfig，也未经 WithHertzOption 注入 hertz retry.Config）时，
// hertz 侧最大尝试次数为 1 ⇒ 谓词一次都不会被调用、重试静默不发生。构造期
// 必须点名告警「需搭配 WithRetryConfig」，且请求只发 1 次。
func TestWithRetryIfFunc_AloneWarnsNoRetry(t *testing.T) {
	cap := captureRetryWarnLogs(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)

	cli := MustNewClient("svc",
		WithEndpoints(srv.URL),
		WithRetryIfFunc(func(_ *protocol.Request, _ *protocol.Response, _ error) bool { return true }),
	)
	t.Cleanup(func() { _ = cli.Close(context.Background()) })

	if !cap.contains("WithRetryConfig") {
		t.Fatalf("WithRetryIfFunc 单独使用时应在构造期告警点名 WithRetryConfig，实际日志: %v", cap.snapshot())
	}

	_, _, _ = cli.DoDetail(context.Background(), http.MethodGet, "/x", nil)
	if got := hits.Load(); got != 1 {
		t.Fatalf("WithRetryIfFunc 单独使用：请求 %d 次，期望 1 次（谓词不会被调用，重试静默不发生）", got)
	}
}

// TestWithRetryIfFunc_WithRetryConfigNoWarn 对照：谓词 + WithRetryConfig 搭配
// 时不告警、重试真正发生（#476 修复不得误伤既有用法）。
func TestWithRetryIfFunc_WithRetryConfigNoWarn(t *testing.T) {
	cap := captureRetryWarnLogs(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)

	cli := MustNewClient("svc",
		WithEndpoints(srv.URL),
		WithRetryIfFunc(func(_ *protocol.Request, _ *protocol.Response, _ error) bool { return true }),
		WithRetryConfig(3, 1*time.Millisecond, 2*time.Millisecond, 0),
	)
	t.Cleanup(func() { _ = cli.Close(context.Background()) })

	if cap.contains("WithRetryIfFunc 单独使用") {
		t.Fatalf("搭配 WithRetryConfig 时不应告警，实际日志: %v", cap.snapshot())
	}

	_, _, _ = cli.DoDetail(context.Background(), http.MethodGet, "/x", nil)
	if got := hits.Load(); got < 2 {
		t.Fatalf("谓词 + WithRetryConfig：请求 %d 次，期望 >= 2", got)
	}
}

// TestWithRetryIfFunc_WithHertzOptionRetryConfigNoWarn 对照：逃生舱形态
// （WithHertzOption(client.WithRetryConfig(...))）已安装 hertz 重试配置 ⇒
// 不告警且重试由 hertz 侧执行（#476 保留逃生舱）。
func TestWithRetryIfFunc_WithHertzOptionRetryConfigNoWarn(t *testing.T) {
	cap := captureRetryWarnLogs(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)

	cli := MustNewClient("svc",
		WithEndpoints(srv.URL),
		WithRetryIfFunc(func(_ *protocol.Request, _ *protocol.Response, _ error) bool { return true }),
		WithHertzOption(client.WithRetryConfig(hertzretry.WithMaxAttemptTimes(3))),
	)
	t.Cleanup(func() { _ = cli.Close(context.Background()) })

	if cap.contains("WithRetryIfFunc 单独使用") {
		t.Fatalf("已注入 hertz retry.Config 时不应告警，实际日志: %v", cap.snapshot())
	}

	_, _, _ = cli.DoDetail(context.Background(), http.MethodGet, "/x", nil)
	if got := hits.Load(); got < 2 {
		t.Fatalf("逃生舱 WithHertzOption(client.WithRetryConfig)：请求 %d 次，期望 >= 2", got)
	}
}
