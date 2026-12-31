package httpx

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestRoundTripper_HeadContentLength 回归（#475）：HEAD 响应没有实体体
// （RFC 9110 §9.3.2），但上游保留的 Content-Length 头描述的是「若为 GET 会
// 返回的表示体大小」。标准库 net/http 对 HEAD 把 resp.ContentLength 置为该
// 头值；桥接层此前无条件用 len(raw)=0 覆写 ContentLength，同一
// http.Response 的字段与头部自相矛盾——调用方用 HEAD 探测对象大小恒得 0。
func TestRoundTripper_HeadContentLength(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nocl":
			// 显式抑制自动 Content-Length：HEAD 响应无 CL 头
			w.Header()["Content-Length"] = nil
			w.WriteHeader(http.StatusOK)
		case "/get":
			w.Header().Set("Content-Length", "8")
			_, _ = w.Write([]byte("12345678"))
		default:
			w.Header().Set("Content-Length", "1234")
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	rt := NewRoundTripper("bridge-head-cl", WithBaseURL(srv.URL))
	defer rt.(*roundTripper).Close(context.Background())

	// 1) HEAD 带 Content-Length 头：ContentLength 字段 == 头值（不是 0）
	req, err := http.NewRequestWithContext(context.Background(), http.MethodHead, srv.URL+"/x", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatalf("HEAD RoundTrip err = %v", err)
	}
	defer resp.Body.Close()
	if got := resp.Header.Get("Content-Length"); got != "1234" {
		t.Fatalf("HEAD header Content-Length = %q, want 1234", got)
	}
	if resp.ContentLength != 1234 {
		t.Fatalf("HEAD ContentLength = %d, want 1234（应与保留的 Content-Length 头一致，标准库语义）", resp.ContentLength)
	}

	// 2) HEAD 无 Content-Length 头：保持 0
	reqNoCL, _ := http.NewRequestWithContext(context.Background(), http.MethodHead, srv.URL+"/nocl", nil)
	respNoCL, err := rt.RoundTrip(reqNoCL)
	if err != nil {
		t.Fatalf("HEAD(nocl) RoundTrip err = %v", err)
	}
	defer respNoCL.Body.Close()
	if got := respNoCL.Header.Get("Content-Length"); got != "" {
		t.Fatalf("HEAD(nocl) header Content-Length = %q, want empty", got)
	}
	if respNoCL.ContentLength != 0 {
		t.Fatalf("HEAD(nocl) ContentLength = %d, want 0", respNoCL.ContentLength)
	}

	// 3) 对照：GET 带体响应 ContentLength 仍等于实体体长度
	reqGet, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/get", nil)
	respGet, err := rt.RoundTrip(reqGet)
	if err != nil {
		t.Fatalf("GET RoundTrip err = %v", err)
	}
	defer respGet.Body.Close()
	body, err := io.ReadAll(respGet.Body)
	if err != nil {
		t.Fatalf("read GET body: %v", err)
	}
	if len(body) != 8 {
		t.Fatalf("GET body len = %d, want 8", len(body))
	}
	if respGet.ContentLength != int64(len(body)) {
		t.Fatalf("GET ContentLength = %d, want %d", respGet.ContentLength, len(body))
	}
}
