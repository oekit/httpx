package httpx

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/oekit/pkg/urlguard"
)

func TestNewStdClientGuardedRedirect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer srv.Close()
	c, err := NewStdClient(StdClientOptions{
		Service: "std-client-test",
		Timeout: 3 * time.Second,
		GuardOptions: []urlguard.GuardOption{
			urlguard.WithAllowCIDRs("127.0.0.0/8"),
		},
		FollowRedirects: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Get(srv.URL)
	if resp != nil {
		resp.Body.Close()
	}
	if err == nil {
		t.Fatal("redirect to metadata endpoint must be rejected")
	}
}

func TestNewStdClientBasicRequest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	c, err := NewStdClient(StdClientOptions{
		Service: "std-client-test",
		Timeout: 3 * time.Second,
		GuardOptions: []urlguard.GuardOption{
			urlguard.WithAllowCIDRs("127.0.0.0/8"),
		},
		Trace: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}
