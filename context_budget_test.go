package httpx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// TestGetJSON_ContextDeadlineBoundsInFlightRequest 回归（#421）：WithStream
// 关掉读超时后，流的总时长预算由调用方 ctx 控制——ctx 到期必须在途请求
// 立即以 context.DeadlineExceeded 结束，而不是等服务端响应（此前 hertz
// 只在重试循环顶部查 ctx，单次请求发出后 ctx 到期零作用）。
func TestGetJSON_ContextDeadlineBoundsInFlightRequest(t *testing.T) {
	const serverDelay = 600 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(serverDelay)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	c := MustNewClient("ctx-deadline",
		WithBaseURL(srv.URL),
		WithStream(), // 读超时=0：预算完全由 ctx 控制
	)
	defer c.Close(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	var out map[string]any
	start := time.Now()
	err := c.GetJSON(ctx, "/slow", &out)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want errors.Is(context.DeadlineExceeded)", err)
	}
	if elapsed >= serverDelay/2 {
		t.Fatalf("elapsed = %v, want < %v（ctx deadline 须约束在途请求）", elapsed, serverDelay/2)
	}
}

// TestGetJSON_ContextCancelAbortsInFlightRequest 回归（#421）：ctx cancel
// 必须立即中止在途请求（返回 context.Canceled），而不是等固定读写超时或
// 服务端响应。
func TestGetJSON_ContextCancelAbortsInFlightRequest(t *testing.T) {
	const serverDelay = 600 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(serverDelay)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	c := MustNewClient("ctx-cancel",
		WithBaseURL(srv.URL),
		WithStream(),
	)
	defer c.Close(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)

	var out map[string]any
	start := time.Now()
	err := c.GetJSON(ctx, "/slow", &out)
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want errors.Is(context.Canceled)", err)
	}
	if elapsed >= serverDelay/2 {
		t.Fatalf("elapsed = %v, want < %v（ctx cancel 须立即中止在途请求）", elapsed, serverDelay/2)
	}
}

// TestStdClient_ContextCancelAbortsInFlightRequest 回归（#421，桥接层）：
// net/http 桥接层的调用方 ctx 预算同样必须压住在途请求（与标准库
// http.Client 行为对齐）。
func TestStdClient_ContextCancelAbortsInFlightRequest(t *testing.T) {
	const serverDelay = 600 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(serverDelay)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	hc := StdClient("ctx-bridge", WithBaseURL(srv.URL), WithStream())
	defer hc.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/slow", nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	start := time.Now()
	resp, err := hc.Do(req)
	elapsed := time.Since(start)
	if resp != nil && resp.Body != nil {
		resp.Body.Close()
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want errors.Is(context.DeadlineExceeded)", err)
	}
	if elapsed >= serverDelay/2 {
		t.Fatalf("elapsed = %v, want < %v（桥接层 ctx deadline 须约束在途请求）", elapsed, serverDelay/2)
	}
}
