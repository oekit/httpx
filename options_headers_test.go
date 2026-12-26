package httpx

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/cloudwego/hertz/pkg/protocol"
)

// headerEchoServer 返回一个把关心的请求头回显成 JSON 的 httptest 服务。
func headerEchoServer(t *testing.T, keys ...string) (*httptest.Server, func() map[string]string) {
	t.Helper()
	var mu sync.Mutex
	seen := make(map[string]string, len(keys))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		for _, k := range keys {
			seen[k] = r.Header.Get(k)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"ok": "1"})
	}))
	t.Cleanup(srv.Close)
	return srv, func() map[string]string {
		mu.Lock()
		defer mu.Unlock()
		out := make(map[string]string, len(seen))
		for k, v := range seen {
			out[k] = v
		}
		return out
	}
}

// TestWithHeaders_StaticHeadersOnEveryRequest 回归（#128）：WithHeaders 声明的
// 静态头对**每请求**注入——纯静态 API-Key 场景此前只能手搓 OnBeforeRequest 闭包。
//
// 覆盖三条路径：封装方法 DoJSON（含无 body 请求）、DoRaw（带 body 请求）、
// 裸 Hertz().Do——静态头走中间件链，三条路径行为必须一致。
func TestWithHeaders_StaticHeadersOnEveryRequest(t *testing.T) {
	srv, headers := headerEchoServer(t, "X-API-Key", "X-Tenant")

	cli := MustNewClient("svc",
		WithBaseURL(srv.URL),
		WithHeaders(map[string]string{"X-API-Key": "key-123", "X-Tenant": "acme"}),
	)

	var out map[string]string
	if err := cli.DoJSON(context.Background(), http.MethodPost, "/pay", nil, &out); err != nil {
		t.Fatalf("DoJSON (no body): %v", err)
	}
	got := headers()
	if got["X-API-Key"] != "key-123" || got["X-Tenant"] != "acme" {
		t.Errorf("DoJSON headers = %v, want X-API-Key=key-123 X-Tenant=acme", got)
	}

	if _, err := cli.DoRaw(context.Background(), http.MethodPost, "/raw", map[string]string{"a": "1"}); err != nil {
		t.Fatalf("DoRaw: %v", err)
	}
	got = headers()
	if got["X-API-Key"] != "key-123" || got["X-Tenant"] != "acme" {
		t.Errorf("DoRaw headers = %v, want X-API-Key=key-123 X-Tenant=acme", got)
	}

	req, resp := protocol.AcquireRequest(), protocol.AcquireResponse()
	defer protocol.ReleaseRequest(req)
	defer protocol.ReleaseResponse(resp)
	req.SetMethod(http.MethodGet)
	req.SetRequestURI(srv.URL + "/bare")
	if err := cli.Hertz().Do(context.Background(), req, resp); err != nil {
		t.Fatalf("bare Hertz().Do: %v", err)
	}
	got = headers()
	if got["X-API-Key"] != "key-123" || got["X-Tenant"] != "acme" {
		t.Errorf("bare Do headers = %v, want X-API-Key=key-123 X-Tenant=acme", got)
	}
}

// TestWithHeader_SinglePair 回归（#128）：WithHeader 单条声明的形态与
// WithHeaders 等价（多值时逐条并入同一张静态头表）。
func TestWithHeader_SinglePair(t *testing.T) {
	srv, headers := headerEchoServer(t, "X-API-KEY")

	cli := MustNewClient("svc",
		WithBaseURL(srv.URL),
		WithHeader("X-API-KEY", "apisix-key"),
	)

	var out map[string]string
	if err := cli.DoJSON(context.Background(), http.MethodGet, "/x", nil, &out); err != nil {
		t.Fatalf("DoJSON: %v", err)
	}
	if got := headers()["X-API-KEY"]; got != "apisix-key" {
		t.Errorf("X-API-KEY = %q, want %q", got, "apisix-key")
	}
}

// TestWithHeaders_MultipleCallsMergeLaterWins 语义钉子：多次 WithHeaders/WithHeader
// 按键合并、后写者赢——配置分两层（基础头 + 场景覆盖头）时无需手工并 map。
func TestWithHeaders_MultipleCallsMergeLaterWins(t *testing.T) {
	srv, headers := headerEchoServer(t, "A", "B", "C")

	cli := MustNewClient("svc",
		WithBaseURL(srv.URL),
		WithHeaders(map[string]string{"A": "1", "B": "1"}),
		WithHeaders(map[string]string{"A": "2", "C": "3"}), // A 覆盖为 2
		WithHeader("B", "4"), // B 覆盖为 4
	)

	var out map[string]string
	if err := cli.DoJSON(context.Background(), http.MethodGet, "/x", nil, &out); err != nil {
		t.Fatalf("DoJSON: %v", err)
	}
	got := headers()
	want := map[string]string{"A": "2", "B": "4", "C": "3"}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("header %s = %q, want %q (merge must be last-writer-wins per key)", k, got[k], v)
		}
	}
}

// TestWithHeaders_UserClosureOverridesStatic 叠加语义：用户 OnBeforeRequest
// 闭包注册在静态头之后（内层）执行 ⇒ 同名键以闭包为准——静态值兜底、
// 动态值（时间戳/签名）覆盖；未冲突的键两者并存。
func TestWithHeaders_UserClosureOverridesStatic(t *testing.T) {
	srv, headers := headerEchoServer(t, "X-API-Key", "1Panel-Timestamp")

	cli := MustNewClient("svc",
		WithBaseURL(srv.URL),
		WithHeaders(map[string]string{"X-API-Key": "static-key"}),
		WithOnBeforeRequest(func(_ context.Context, r *protocol.Request) error {
			r.SetHeader("1Panel-Timestamp", "1700000000") // 动态签名族：每请求现算
			r.SetHeader("X-API-Key", "dynamic-key")       // 同名覆盖
			return nil
		}),
	)

	var out map[string]string
	if err := cli.DoJSON(context.Background(), http.MethodGet, "/x", nil, &out); err != nil {
		t.Fatalf("DoJSON: %v", err)
	}
	got := headers()
	if got["X-API-Key"] != "dynamic-key" {
		t.Errorf("X-API-Key = %q, want %q (user closure runs inside the static-header mw)", got["X-API-Key"], "dynamic-key")
	}
	if got["1Panel-Timestamp"] != "1700000000" {
		t.Errorf("1Panel-Timestamp = %q, want %q (closure-added keys pass through)", got["1Panel-Timestamp"], "1700000000")
	}
}

// TestWithHeaders_CaseInsensitiveCanonicalLastWins 钉住头名大小写规范化：
// 大小写不同的同名头是同一个键，多次调用后写覆盖，结果不依赖 map 遍历
// 顺序。
func TestWithHeaders_CaseInsensitiveCanonicalLastWins(t *testing.T) {
	srv, headers := headerEchoServer(t, "X-API-Key")

	cli := MustNewClient("svc",
		WithBaseURL(srv.URL),
		WithHeader("X-API-Key", "first"),
		WithHeaders(map[string]string{"x-api-key": "second"}),
		WithHeader("X-Api-Key", "third"),
	)

	var out map[string]string
	if err := cli.DoJSON(context.Background(), http.MethodGet, "/x", nil, &out); err != nil {
		t.Fatalf("DoJSON: %v", err)
	}
	if got := headers()["X-API-Key"]; got != "third" {
		t.Errorf("X-API-Key = %q, want %q (canonical case-insensitive last writer wins)", got, "third")
	}
	// 存储表本身也应是规范化键，只有一个条目
	if got, ok := cli.headers["X-Api-Key"]; !ok || got != "third" {
		t.Errorf("canonical stored header = %q (ok=%v), want X-Api-Key=third", got, ok)
	}
	if len(cli.headers) != 1 {
		t.Errorf("len(headers) = %d, want 1（大小写重复键应归并为一个）", len(cli.headers))
	}
}

// TestWithHeaders_SameMapCanonicalConflictErrors 钉住同一 map 内规范化后的
// 冲突：不同取值必须构造期报错（不靠 map 随机顺序决定赢家），并点名冲突头。
func TestWithHeaders_SameMapCanonicalConflictErrors(t *testing.T) {
	c, err := NewClient("svc",
		WithBaseURL("http://example.com"),
		WithHeaders(map[string]string{
			"X-API-Key": "a",
			"x-api-key": "b",
		}),
	)
	if err == nil {
		c.Close(context.Background())
		t.Fatal("expected construct error for conflicting canonical header keys")
	}
	if c != nil {
		t.Errorf("failed construction should return nil client, got %v", c)
	}
	if !strings.Contains(err.Error(), "X-Api-Key") {
		t.Errorf("error should name canonical header X-Api-Key, got %v", err)
	}
	if !strings.Contains(err.Error(), "WithHeaders") {
		t.Errorf("error should name WithHeaders option, got %v", err)
	}
}

// TestWithHeaders_SameMapCanonicalSameValueAllowed 钉住同 map 内大小写重复
// 但取值相同：不是冲突，正常合并为一个规范化键。
func TestWithHeaders_SameMapCanonicalSameValueAllowed(t *testing.T) {
	srv, headers := headerEchoServer(t, "X-API-Key")
	cli := MustNewClient("svc",
		WithBaseURL(srv.URL),
		WithHeaders(map[string]string{
			"X-API-Key": "same",
			"x-api-key": "same",
		}),
	)
	var out map[string]string
	if err := cli.DoJSON(context.Background(), http.MethodGet, "/x", nil, &out); err != nil {
		t.Fatalf("DoJSON: %v", err)
	}
	if got := headers()["X-API-Key"]; got != "same" {
		t.Errorf("X-API-Key = %q, want same", got)
	}
}

// TestWithHeaders_RejectsInvalidHeaderNameAndValue 回归（#420）：
// CanonicalMIMEHeaderKey 只对空串返回空串，空格/冒号/CRLF 等非法头名会被
// 原样返回——此前构造期只拦空串，非法头名/含 CRLF 的头值放行到请求期。
// 修复后 WithHeaders/WithHeader 在构造期按 RFC 7230 显式报错。
func TestWithHeaders_RejectsInvalidHeaderNameAndValue(t *testing.T) {
	badKeys := []string{
		"",
		"X Bad",
		"X\nY",
		"X\r\nY",
		"X:Y",
		"X\tY",
		"\x01X",
	}
	for _, k := range badKeys {
		c, err := NewClient("svc", WithBaseURL("http://example.com"), WithHeader(k, "v"))
		if err == nil {
			c.Close(context.Background())
			t.Errorf("WithHeader(%q, v): expected construct error for invalid header name", k)
			continue
		}
		if !strings.Contains(err.Error(), "WithHeaders") || !strings.Contains(err.Error(), "非法头名") {
			t.Errorf("WithHeader(%q, v) error = %v, want WithHeaders invalid-name guidance", k, err)
		}
	}

	badValues := []string{
		"ok\r\nInjected: 1",
		"value\nnext",
		"value\rnext",
		"nul\x00byte",
		"ctrl\x01byte",
	}
	for _, v := range badValues {
		c, err := NewClient("svc", WithBaseURL("http://example.com"), WithHeader("X-Test", v))
		if err == nil {
			c.Close(context.Background())
			t.Errorf("WithHeader(X-Test, %q): expected construct error for invalid header value", v)
			continue
		}
		if !strings.Contains(err.Error(), "WithHeaders") || !strings.Contains(err.Error(), "非法字符") {
			t.Errorf("WithHeader(X-Test, %q) error = %v, want WithHeaders invalid-value guidance", v, err)
		}
	}

	// 合法 token 头名与普通值不受误伤。
	c, err := NewClient("svc",
		WithBaseURL("http://example.com"),
		WithHeaders(map[string]string{
			"X-API_Key.1": "valid-value",
			"X-Other":     "with\ttab",
		}),
	)
	if err != nil {
		t.Fatalf("valid headers rejected: %v", err)
	}
	c.Close(context.Background())
}
