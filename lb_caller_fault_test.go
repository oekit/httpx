package httpx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/oekit/httpx/codec"
	"github.com/oekit/httpx/loadbalance"
	"github.com/oekit/registry"
)

// 本文件覆盖 #355「buildBody 本地错误按节点故障回写 LB DoneInfo」的修复面。
//
// buildBody 失败（JSON 序列化失败 / 本地文件读不到）是**调用方侧的本地错误**，
// 节点零触达；此前以非 nil 的 di.Err 回写 ⇒ p2c 对「碰巧被选中的节点」记 1s
// EWMA 惩罚 ⇒ 一串坏请求把 LB 统计打脏，p2c 的「慢节点撬流」信号被淹没。
// 口径与 nns-endpoint #124 确立的红线一致：「调用方错误不得惩罚碰巧被选中的
// 节点」（该仓以 nodeFaultErr 归一为 nil）。

// TestBuildBodyFailure_NoNodePenalty 是 #355 的钉子测试：本地失败回写时
//   - 句柄仍须闭合（#204 契约不变）；
//   - DoneInfo.Err 必须为 nil（不构成节点故障 ⇒ p2c 不记 1s 惩罚）；
//   - DoneInfo.CallerFault 为 true（未触达节点 ⇒ p2c 不采样）。
func TestBuildBodyFailure_NoNodePenalty(t *testing.T) {
	cases := []struct {
		name string
		call func(c *Client) error
	}{
		{
			name: "DoCodec 序列化失败",
			call: func(c *Client) error {
				return c.DoCodec(context.Background(), codec.DefaultName, http.MethodPost, "/x",
					map[string]any{"ch": make(chan int)}, nil)
			},
		},
		{
			name: "UploadFile 本地文件缺失",
			call: func(c *Client) error {
				return c.UploadFile(context.Background(), "/x", "/nonexistent/httpx-no-such-file-355", "file", nil, nil)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			var mu sync.Mutex
			var got []loadbalance.DoneInfo
			sel, err := loadbalance.NewSelector(loadbalance.StrategyP2C,
				loadbalance.WithDoneHook(func(_ context.Context, _ loadbalance.Node, di loadbalance.DoneInfo) {
					mu.Lock()
					got = append(got, di)
					mu.Unlock()
				}))
			if err != nil {
				t.Fatal(err)
			}

			stub := &stubNNSClient{instances: []registry.Instance{{IP: hostOf(srv), Port: portOf(srv)}}}
			c := MustNewClient("caller-fault-svc", WithNNS("caller-fault-svc", stub), WithSelector(sel))
			defer c.Close(context.Background())
			c.endpointManager.refreshNodes(context.Background())

			if err := tc.call(c); err == nil {
				t.Fatal("expected local build error")
			}

			mu.Lock()
			defer mu.Unlock()
			if len(got) != 1 {
				t.Fatalf("done 回写次数 = %d, want 1（#204：句柄必须闭合）", len(got))
			}
			if got[0].Err != nil {
				t.Errorf("DoneInfo.Err = %v, want nil（调用方侧本地错误不得按节点故障回写，#355）", got[0].Err)
			}
			if !got[0].CallerFault {
				t.Error("DoneInfo.CallerFault = false, want true（本地失败须标记未触达节点）")
			}
			if hits.Load() != 0 {
				t.Errorf("hits = %d, want 0（本地错误不得触网）", hits.Load())
			}
		})
	}
}
