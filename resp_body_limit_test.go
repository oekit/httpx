package httpx

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// bodyLimitTestServer 启动一个对所有路径返回 payload 字节的服务端（#459）：
// chunked=true 时先 Flush 再写体，逼出 chunked 编码（无 Content-Length）。
func bodyLimitTestServer(t *testing.T, payload int, chunked bool, contentType string) *httptest.Server {
	t.Helper()
	data := bytes.Repeat([]byte("a"), payload)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if contentType != "" {
			w.Header().Set("Content-Type", contentType)
		}
		if chunked {
			w.WriteHeader(http.StatusOK)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestClientRespBodyLimit 表驱动回归（#459）：引擎层 Client 读响应体必须有
// 字节上限——旧实现无任何上限，超限输入会 err==nil 且返回完整超限响应体；
// 新实现以 ErrRespBodyTooLarge 拒绝且不返回响应体。用 WithMaxRespBodySize
// 的小上限覆盖固定长度/chunked/SSE 流式分支与 option 覆盖顺序，不依赖大内存。
func TestClientRespBodyLimit(t *testing.T) {
	const smallCap = 1024
	capped := []ClientOption{WithMaxRespBodySize(smallCap)}
	cases := []struct {
		name         string
		payload      int
		chunked      bool
		contentType  string
		opts         []ClientOption
		wantTooLarge bool
		wantLen      int
	}{
		{
			name:    "上限内刚好放行（固定长度 == cap）",
			payload: smallCap,
			opts:    capped,
			wantLen: smallCap,
		},
		{
			name:         "固定长度超限一字节被拒",
			payload:      smallCap + 1,
			opts:         capped,
			wantTooLarge: true,
		},
		{
			name:         "chunked 超限被拒",
			payload:      smallCap + 1,
			chunked:      true,
			opts:         capped,
			wantTooLarge: true,
		},
		{
			name:         "SSE Content-Type 流式分支同样封顶",
			payload:      smallCap + 1,
			chunked:      true,
			contentType:  "text/event-stream",
			opts:         capped,
			wantTooLarge: true,
		},
		{
			name:    "调大上限放行",
			payload: 3000,
			opts:    []ClientOption{WithMaxRespBodySize(4096)},
			wantLen: 3000,
		},
		{
			name:    "WithUnboundedRespBody 显式无界放行",
			payload: 3000,
			opts:    []ClientOption{WithUnboundedRespBody()},
			wantLen: 3000,
		},
		{
			name:         "后写 WithMaxRespBodySize 覆盖 WithUnboundedRespBody",
			payload:      3000,
			opts:         []ClientOption{WithUnboundedRespBody(), WithMaxRespBodySize(smallCap)},
			wantTooLarge: true,
		},
		{
			name:    "后写 WithUnboundedRespBody 覆盖 WithMaxRespBodySize",
			payload: 3000,
			opts:    []ClientOption{WithMaxRespBodySize(smallCap), WithUnboundedRespBody()},
			wantLen: 3000,
		},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			srv := bodyLimitTestServer(t, tt.payload, tt.chunked, tt.contentType)
			opts := append([]ClientOption{WithBaseURL(srv.URL), WithTimeout(5 * time.Second)}, tt.opts...)
			c, err := NewClient("svc", opts...)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			raw, err := c.DoRaw(context.Background(), http.MethodGet, "/x", nil)
			if tt.wantTooLarge {
				if !errors.Is(err, ErrRespBodyTooLarge) {
					t.Fatalf("DoRaw 超限应返回 ErrRespBodyTooLarge，实际 err=%v len(raw)=%d", err, len(raw))
				}
				if len(raw) != 0 {
					t.Errorf("超限不应返回响应体，实际 len(raw)=%d", len(raw))
				}
				return
			}
			if err != nil {
				t.Fatalf("DoRaw: %v", err)
			}
			if len(raw) != tt.wantLen {
				t.Errorf("len(raw) = %d, want %d", len(raw), tt.wantLen)
			}
		})
	}
}

// TestClientRespBodyLimit_AllEntryPoints 共享 exec 骨架的全部入口与桥接层
// 都受同一上限约束（#459）：任一入口漏网都等于上限形同虚设。
func TestClientRespBodyLimit_AllEntryPoints(t *testing.T) {
	const (
		smallCap = 1024
		payload  = smallCap + 1
	)
	srv := bodyLimitTestServer(t, payload, true, "")
	baseOpts := []ClientOption{WithBaseURL(srv.URL), WithTimeout(5 * time.Second), WithMaxRespBodySize(smallCap)}

	entries := []struct {
		name string
		call func(t *testing.T) (status int, body []byte, err error)
	}{
		{
			name: "DoRaw",
			call: func(t *testing.T) (int, []byte, error) {
				c, err := NewClient("svc", baseOpts...)
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
				body, err := c.DoRaw(context.Background(), http.MethodGet, "/x", nil)
				return 0, body, err
			},
		},
		{
			name: "DoDetail",
			call: func(t *testing.T) (int, []byte, error) {
				c, err := NewClient("svc", baseOpts...)
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
				return c.DoDetail(context.Background(), http.MethodGet, "/x", nil)
			},
		},
		{
			name: "GetJSON",
			call: func(t *testing.T) (int, []byte, error) {
				c, err := NewClient("svc", baseOpts...)
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
				var out map[string]any
				err = c.GetJSON(context.Background(), "/x", &out)
				if out != nil {
					t.Errorf("超限不应反序列化到 out，实际 out=%v", out)
				}
				return 0, nil, err
			},
		},
		{
			name: "PostJSON",
			call: func(t *testing.T) (int, []byte, error) {
				c, err := NewClient("svc", baseOpts...)
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
				var out map[string]any
				err = c.PostJSON(context.Background(), "/x", map[string]any{"k": "v"}, &out)
				if out != nil {
					t.Errorf("超限不应反序列化到 out，实际 out=%v", out)
				}
				return 0, nil, err
			},
		},
		{
			name: "UploadBytes",
			call: func(t *testing.T) (int, []byte, error) {
				c, err := NewClient("svc", baseOpts...)
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
				var out map[string]any
				err = c.UploadBytes(context.Background(), "/x", []byte("z"), "file", "f.txt", nil, &out)
				return 0, nil, err
			},
		},
		{
			name: "RoundTripper 桥接层",
			call: func(t *testing.T) (int, []byte, error) {
				rt, err := NewRoundTripperE("svc", baseOpts...)
				if err != nil {
					t.Fatalf("NewRoundTripperE: %v", err)
				}
				req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/x", nil)
				if err != nil {
					t.Fatalf("NewRequest: %v", err)
				}
				resp, err := rt.RoundTrip(req)
				if err != nil {
					return 0, nil, err
				}
				defer resp.Body.Close()
				body, rerr := io.ReadAll(resp.Body)
				return resp.StatusCode, body, rerr
			},
		},
	}
	for _, entry := range entries {
		t.Run(entry.name, func(t *testing.T) {
			status, body, err := entry.call(t)
			if !errors.Is(err, ErrRespBodyTooLarge) {
				t.Fatalf("超限应返回 ErrRespBodyTooLarge，实际 err=%v len(body)=%d status=%d", err, len(body), status)
			}
			if len(body) != 0 {
				t.Errorf("超限不应返回响应体，实际 len(body)=%d", len(body))
			}
		})
	}
}

// TestClientRespBodyLimit_DefaultAndConstruct 钉住缺省上限（64 MiB，与
// pkg/httpjson 同口径）的装配与非法值构造期报错（#459）。
func TestClientRespBodyLimit_DefaultAndConstruct(t *testing.T) {
	t.Run("缺省上限 64MiB 装配进 hertz", func(t *testing.T) {
		c, err := NewClient("svc")
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		if DefaultMaxRespBodySize != 64<<20 {
			t.Fatalf("DefaultMaxRespBodySize = %d, want 64 MiB", DefaultMaxRespBodySize)
		}
		if got := c.maxRespBodySize; got != DefaultMaxRespBodySize {
			t.Errorf("c.maxRespBodySize = %d, want %d", got, DefaultMaxRespBodySize)
		}
		if got := c.Hertz().GetOptions().MaxResponseBodySize; got != DefaultMaxRespBodySize {
			t.Errorf("hertz MaxResponseBodySize = %d, want %d", got, DefaultMaxRespBodySize)
		}
	})
	t.Run("WithMaxRespBodySize 覆盖缺省", func(t *testing.T) {
		c, err := NewClient("svc", WithMaxRespBodySize(2048))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		if got := c.Hertz().GetOptions().MaxResponseBodySize; got != 2048 {
			t.Errorf("hertz MaxResponseBodySize = %d, want 2048", got)
		}
	})
	t.Run("WithUnboundedRespBody 显式无界", func(t *testing.T) {
		c, err := NewClient("svc", WithUnboundedRespBody())
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		if got := c.Hertz().GetOptions().MaxResponseBodySize; got != 0 {
			t.Errorf("hertz MaxResponseBodySize = %d, want 0（无界）", got)
		}
		if got := c.maxRespBodySize; got != -1 {
			t.Errorf("c.maxRespBodySize = %d, want -1（显式无界标记）", got)
		}
	})
	t.Run("非法值构造期报错", func(t *testing.T) {
		for _, n := range []int{0, -1} {
			if _, err := NewClient("svc", WithMaxRespBodySize(n)); err == nil || !strings.Contains(err.Error(), "WithMaxRespBodySize") {
				t.Errorf("WithMaxRespBodySize(%d) 应构造期报错（含选项名），实际 err=%v", n, err)
			}
		}
	})
}

// TestClientRespBodyTooLarge_NotRetried 超限是确定性终态（#459）：配置了重试
// 也不应重放——同一上游同一上限重试只会再撞限、空烧重试预算。
func TestClientRespBodyTooLarge_NotRetried(t *testing.T) {
	const smallCap = 1024
	var hits atomic.Int32
	data := bytes.Repeat([]byte("a"), smallCap+1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(srv.Close)

	c, err := NewClient("svc",
		WithBaseURL(srv.URL),
		WithTimeout(5*time.Second),
		WithMaxRespBodySize(smallCap),
		WithRetryConfig(3, 0, 0, 0),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := c.DoRaw(context.Background(), http.MethodGet, "/x", nil); !errors.Is(err, ErrRespBodyTooLarge) {
		t.Fatalf("应返回 ErrRespBodyTooLarge，实际 err=%v", err)
	}
	if got := hits.Load(); got != 1 {
		t.Errorf("超限不应重试：上游命中 %d 次, want 1", got)
	}
}

// TestDoOnceRespBodyLimit 表驱动回归（#459）：低阶原语 DoOnce 同口径有界读
// 响应体（缺省 64 MiB，可经选项调整/显式无界）；旧实现 io.ReadAll 无上限，
// 超限输入会 err==nil 且返回完整超限响应体。
func TestDoOnceRespBodyLimit(t *testing.T) {
	const smallCap = 1024
	cases := []struct {
		name         string
		payload      int
		chunked      bool
		opts         []DoOnceOption
		wantTooLarge bool
		wantLen      int
		wantCfgErr   string
	}{
		{
			name:    "上限内刚好放行（固定长度 == cap）",
			payload: smallCap,
			opts:    []DoOnceOption{WithDoOnceMaxBodySize(smallCap)},
			wantLen: smallCap,
		},
		{
			name:         "固定长度超限一字节被拒",
			payload:      smallCap + 1,
			opts:         []DoOnceOption{WithDoOnceMaxBodySize(smallCap)},
			wantTooLarge: true,
		},
		{
			name:         "chunked 超限被拒",
			payload:      smallCap + 1,
			chunked:      true,
			opts:         []DoOnceOption{WithDoOnceMaxBodySize(smallCap)},
			wantTooLarge: true,
		},
		{
			name:    "调大上限放行",
			payload: 3000,
			opts:    []DoOnceOption{WithDoOnceMaxBodySize(4096)},
			wantLen: 3000,
		},
		{
			name:    "WithDoOnceUnboundedBody 显式无界放行",
			payload: 3000,
			opts:    []DoOnceOption{WithDoOnceUnboundedBody()},
			wantLen: 3000,
		},
		{
			name:    "后写无界覆盖上限",
			payload: 3000,
			opts:    []DoOnceOption{WithDoOnceMaxBodySize(smallCap), WithDoOnceUnboundedBody()},
			wantLen: 3000,
		},
		{
			name:         "后写上限覆盖无界",
			payload:      3000,
			opts:         []DoOnceOption{WithDoOnceUnboundedBody(), WithDoOnceMaxBodySize(smallCap)},
			wantTooLarge: true,
		},
		{
			name:       "零上限非法且不发请求",
			payload:    10,
			opts:       []DoOnceOption{WithDoOnceMaxBodySize(0)},
			wantCfgErr: "WithDoOnceMaxBodySize",
		},
		{
			name:       "负上限非法且不发请求",
			payload:    10,
			opts:       []DoOnceOption{WithDoOnceMaxBodySize(-1)},
			wantCfgErr: "WithDoOnceMaxBodySize",
		},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			srv := bodyLimitTestServer(t, tt.payload, tt.chunked, "")
			rt := &recordingTransport{inner: http.DefaultTransport}
			hc := &http.Client{Transport: rt}
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/x", nil)
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			status, body, err := DoOnce(context.Background(), hc, req, tt.opts...)
			if tt.wantCfgErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantCfgErr) {
					t.Fatalf("非法选项应报错（含 %q），实际 err=%v", tt.wantCfgErr, err)
				}
				if status != 0 || body != nil {
					t.Errorf("非法选项不应发请求：got status=%d len(body)=%d", status, len(body))
				}
				if got := rt.calls.Load(); got != 0 {
					t.Errorf("非法选项时 Transport 被调用 %d 次, want 0", got)
				}
				return
			}
			if tt.wantTooLarge {
				if !errors.Is(err, ErrRespBodyTooLarge) {
					t.Fatalf("DoOnce 超限应返回 ErrRespBodyTooLarge，实际 err=%v len(body)=%d", err, len(body))
				}
				if status != http.StatusOK {
					t.Errorf("超限时 status = %d, want 200（状态码仍返回）", status)
				}
				if body != nil {
					t.Errorf("超限时 body 应为 nil，实际 len=%d", len(body))
				}
				return
			}
			if err != nil {
				t.Fatalf("DoOnce: %v", err)
			}
			if status != http.StatusOK {
				t.Errorf("status = %d, want 200", status)
			}
			if len(body) != tt.wantLen {
				t.Errorf("len(body) = %d, want %d", len(body), tt.wantLen)
			}
		})
	}
}

// TestDoOnceRespBodyTooLarge_ClosesBody 超限路径响应体仍必须被关闭（连接
// 复用/资源释放前提，#459）。
func TestDoOnceRespBodyTooLarge_ClosesBody(t *testing.T) {
	srv := bodyLimitTestServer(t, 64, false, "")
	var tracked *closeTrackingBody
	hc := &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			return nil, err
		}
		tracked = &closeTrackingBody{ReadCloser: resp.Body}
		resp.Body = tracked
		return resp, nil
	})}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/x", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	status, body, err := DoOnce(context.Background(), hc, req, WithDoOnceMaxBodySize(16))
	if !errors.Is(err, ErrRespBodyTooLarge) {
		t.Fatalf("应返回 ErrRespBodyTooLarge，实际 err=%v", err)
	}
	if status != http.StatusOK || body != nil {
		t.Errorf("超限应返回 (200, nil)，实际 (%d, len=%d)", status, len(body))
	}
	if tracked == nil || !tracked.closed.Load() {
		t.Error("超限路径响应体未被关闭")
	}
}

// TestDoOnceRespBodyLimit_DefaultConfig 钉住 DoOnce 缺省上限与引擎层/
// pkg/httpjson 同口径（64 MiB，#459）。
func TestDoOnceRespBodyLimit_DefaultConfig(t *testing.T) {
	if got := defaultDoOnceConfig().maxBodySize; got != DefaultMaxRespBodySize {
		t.Errorf("DoOnce 缺省上限 = %d, want %d（DefaultMaxRespBodySize）", got, DefaultMaxRespBodySize)
	}
}
