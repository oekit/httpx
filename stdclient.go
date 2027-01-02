package httpx

import (
	"net/http"
	"sync"
	"time"

	"github.com/oekit/pkg/urlguard"
	"github.com/oekit/tracing/httpotel"
)

// StdClientOptions configures a guarded standard-library http.Client assembled
// from httpx's round tripper, urlguard and optional OTel client spans.
type StdClientOptions struct {
	// Service is used as the metrics / circuit-breaker label.
	Service string
	// Timeout is the total per-request timeout; zero uses DefaultStdTimeout.
	Timeout time.Duration
	// BaseURL is optional; empty addresses the request URL directly.
	BaseURL string
	// BearerToken, when set, adds an Authorization bearer header.
	BearerToken string
	// Header adds fixed request headers.
	Header map[string]string
	// GuardOptions configures the SSRF guard. Empty uses urlguard defaults.
	GuardOptions []urlguard.GuardOption
	// FollowRedirects enables guarded per-hop redirect checks. False returns
	// 3xx responses to the caller unchanged.
	FollowRedirects bool
	// RetryAttempts > 1 enables httpx retries.
	RetryAttempts int
	// Trace wraps the transport with an OTel client span and traceparent
	// injection. The wrapper is built lazily on first request so that clients
	// constructed before tracing initialization still pick up the tracer.
	Trace bool
}

// DefaultStdTimeout is the default timeout for NewStdClient.
const DefaultStdTimeout = 30 * time.Second

// NewStdClient assembles a guarded net/http Client on top of httpx.
func NewStdClient(opts StdClientOptions) (*http.Client, error) {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultStdTimeout
	}
	guardOpts := opts.GuardOptions
	if len(guardOpts) == 0 {
		guardOpts = []urlguard.GuardOption{}
	}
	guard, err := urlguard.New(guardOpts...)
	if err != nil {
		return nil, err
	}
	clientOpts := []ClientOption{
		WithTimeout(timeout),
		WithSafeDial(guardOpts...),
	}
	if opts.BaseURL != "" {
		clientOpts = append(clientOpts, WithBaseURL(opts.BaseURL))
	}
	if opts.BearerToken != "" {
		clientOpts = append(clientOpts, WithBearerToken(opts.BearerToken))
	}
	for k, v := range opts.Header {
		if k != "" {
			clientOpts = append(clientOpts, WithHeader(k, v))
		}
	}
	if opts.RetryAttempts > 1 {
		clientOpts = append(clientOpts,
			WithRetryConfig(uint(opts.RetryAttempts), 100*time.Millisecond, 2*time.Second, 200*time.Millisecond))
	}
	rt, err := NewRoundTripperE(opts.Service, clientOpts...)
	if err != nil {
		return nil, err
	}
	var transport http.RoundTripper = rt
	if opts.Trace {
		transport = &lazyOtelTransport{base: rt}
	}
	c := &http.Client{Transport: transport, Timeout: timeout}
	if opts.FollowRedirects {
		c.CheckRedirect = urlguard.RedirectCheck(guard)
	} else {
		c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	return c, nil
}

type lazyOtelTransport struct {
	base http.RoundTripper
	once sync.Once
	rt   http.RoundTripper
}

func (t *lazyOtelTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.once.Do(func() { t.rt = httpotel.WrapTransport(t.base) })
	return t.rt.RoundTrip(req)
}
