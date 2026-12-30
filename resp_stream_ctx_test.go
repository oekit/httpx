package httpx

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/oekit/concurrency/async"
)

// sseTrickleServer 是永续 SSE 响应（#465 探针同形态）：每 20ms 吐 1 字节、
// 永不关闭；handler 在客户端断开（r.Context().Done）或写失败时退出，避免
// httptest.Server.Close 被无限流卡住。
func sseTrickleServer(t *testing.T) (*httptest.Server, <-chan struct{}) {
	t.Helper()
	closed := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(closed)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		f, ok := w.(http.Flusher)
		if ok {
			f.Flush()
		}
		tk := time.NewTicker(20 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-tk.C:
				if _, err := w.Write([]byte("a")); err != nil {
					return
				}
				if ok {
					f.Flush()
				}
			}
		}
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return srv, closed
}

// chunkedOverLimitServer 先快发 bodySize 字节，再无限续发 chunk（#465 超限
// 场景）：客户端超限后若走优雅跳余（skipRest）会无限循环，必须断连。
func chunkedOverLimitServer(t *testing.T, bodySize int) (*httptest.Server, <-chan struct{}) {
	t.Helper()
	closed := make(chan struct{})
	chunk := make([]byte, 8<<10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(closed)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		f, ok := w.(http.Flusher)
		if ok {
			f.Flush()
		}
		if _, err := w.Write(make([]byte, bodySize)); err != nil {
			return
		}
		if ok {
			f.Flush()
		}
		tk := time.NewTicker(20 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-tk.C:
				if _, err := w.Write(chunk); err != nil {
					return
				}
				if ok {
					f.Flush()
				}
			}
		}
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return srv, closed
}

// doRawWithin 在 watchdog 内调用 DoRaw：旧实现会无限挂死，用独立 goroutine
// 收结果让回归用例在有限时间内判红而不是拖死整个测试二进制。
func doRawWithin(t *testing.T, c *Client, ctx context.Context, watchdog time.Duration) (time.Duration, error) {
	t.Helper()
	done := make(chan error, 1)
	start := time.Now()
	async.GoSafeWithErrChannel(done, func() error {
		_, err := c.DoRaw(ctx, http.MethodGet, "/sse", nil)
		return err
	})
	select {
	case err := <-done:
		return time.Since(start), err
	case <-time.After(watchdog):
		t.Fatalf("DoRaw 在 %v 内未返回：排水阶段不受 ctx/超限约束（挂死）", watchdog)
		return 0, nil
	}
}

// TestDoRaw_StreamDrainRespectsContextCancel 回归 #465：SSE 响应的排水阶段
// （drainRespBodyStream）在调用方 ctx 取消后必须即时返回 context.Canceled。
// 覆盖缺省 client（无 WithStream，SSE 由 hertz 强制走 BodyStream 分支）与
// WithStream（读超时=0）两种形态。
func TestDoRaw_StreamDrainRespectsContextCancel(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []ClientOption
	}{
		{name: "缺省 client", opts: nil},
		{name: "WithStream", opts: []ClientOption{WithStream()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := sseTrickleServer(t)
			opts := append([]ClientOption{WithBaseURL(srv.URL), WithTimeout(5 * time.Second)}, tc.opts...)
			c, err := NewClient("sse-cancel", opts...)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer c.Close(context.Background())

			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(100*time.Millisecond, cancel)

			elapsed, err := doRawWithin(t, c, ctx, 2*time.Second)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v, want errors.Is(context.Canceled)", err)
			}
			if elapsed >= time.Second {
				t.Fatalf("elapsed = %v, want < 1s（ctx 取消后排水阶段须即时返回）", elapsed)
			}
		})
	}
}

// TestDoRaw_StreamDrainRespectsContextDeadline 回归 #465：调用方 ctx 截止
// （context.WithTimeout，DoDeadline 语义面）同样必须约束排水阶段，即时以
// context.DeadlineExceeded 返回。
func TestDoRaw_StreamDrainRespectsContextDeadline(t *testing.T) {
	srv, _ := sseTrickleServer(t)
	c := MustNewClient("sse-deadline",
		WithBaseURL(srv.URL),
		WithTimeout(5*time.Second),
	)
	defer c.Close(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	elapsed, err := doRawWithin(t, c, ctx, 2*time.Second)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want errors.Is(context.DeadlineExceeded)", err)
	}
	if elapsed >= time.Second {
		t.Fatalf("elapsed = %v, want < 1s（ctx 截止后排水阶段须即时返回）", elapsed)
	}
}

// TestDoRaw_StreamOverLimitImmediateErrorAndClose 回归 #465：WithStream +
// 超限流式响应（1 MiB 上限、发满后无限续发 chunk）必须在读满上限后即时返回
// ErrRespBodyTooLarge，并断开底层连接（不能走 skipRest 优雅跳余无限挂死）。
func TestDoRaw_StreamOverLimitImmediateErrorAndClose(t *testing.T) {
	const limit = 1 << 20
	srv, closed := chunkedOverLimitServer(t, limit)
	c := MustNewClient("sse-overlimit",
		WithBaseURL(srv.URL),
		WithStream(),
		WithMaxRespBodySize(limit),
	)
	defer c.Close(context.Background())

	elapsed, err := doRawWithin(t, c, context.Background(), 2*time.Second)
	if !errors.Is(err, ErrRespBodyTooLarge) {
		t.Fatalf("err = %v, want errors.Is(ErrRespBodyTooLarge)", err)
	}
	if elapsed >= time.Second {
		t.Fatalf("elapsed = %v, want < 1s（超限错误须即时返回，不被优雅关闭推迟）", elapsed)
	}
	// 连接须被关闭：服务端 handler 在客户端断开后退出（r.Context().Done /
	// 写失败），否则连接保持 active、服务端 Close 被阻塞。
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("超限后服务端连接未在 1s 内释放（连接仍 active）")
	}
}

// TestDoRaw_SSENormalEndStillReturnsBody 对照：正常收尾的 SSE 响应仍按原
// 语义返回完整响应体（#465 修复不破坏 #459 的正常流式读取面）。
func TestDoRaw_SSENormalEndStillReturnsBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		_, _ = io.WriteString(w, "abc")
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	c := MustNewClient("sse-ok", WithBaseURL(srv.URL), WithTimeout(5*time.Second))
	defer c.Close(context.Background())

	done := make(chan error, 1)
	async.GoSafeWithErrChannel(done, func() error {
		raw, err := c.DoRaw(context.Background(), http.MethodGet, "/sse", nil)
		if err != nil {
			return err
		}
		if string(raw) != "abc" {
			return errors.New("body = " + string(raw) + ", want abc")
		}
		return nil
	})
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("DoRaw 正常 SSE: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("正常收尾的 SSE 响应未在 2s 内返回")
	}
}
