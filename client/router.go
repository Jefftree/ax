// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"

	"github.com/google/ax/internal/tunnel"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

const (
	defaultRouterServiceAccount = "ax-server"
	ateSystemNamespace          = "ate-system"
	atenetRouterService         = "svc/atenet-router"
	atenetRouterHTTPSPort       = 443
	targetActorHeader           = "ate-target-actor"
)

// RouterOptions configures how DialRouter reaches Substrate's atenet-router.
// The zero value resolves the active kubeconfig context, requests a short-lived
// mTLS client certificate for ax-system/ax-server, and port-forwards
// ate-system/svc/atenet-router:443.
type RouterOptions struct {
	// Context is the kubeconfig context of the cluster. Empty means
	// $KUBECONTEXT, then the current context.
	Context string
	// Namespace is the Kubernetes namespace whose ServiceAccount identity is
	// requested for mTLS. Empty means "ax-system" (or $AX_SYSTEM_NAMESPACE first
	// when FromEnv is set).
	Namespace string
	// ServiceAccount is the ServiceAccount name requested for the mTLS client
	// certificate. Empty means "ax-server".
	ServiceAccount string
	// RouterURL is the base URL of atenet-router (for example
	// "https://atenet-router.ate-system.svc.cluster.local:443"). When empty
	// (and $AX_ROUTER_URL is not used via FromEnv), DialRouter starts an
	// ephemeral port-forward to ate-system/svc/atenet-router:443.
	RouterURL string
	// TLSConfig overrides the mTLS configuration used to connect to
	// atenet-router. When nil and the router URL uses https, DialRouter fetches
	// the servicedns trust bundle and a podidentity client certificate from the
	// cluster. DialRouter clones TLSConfig and sets NextProtos to ["http/1.1"]
	// so both streaming HTTP and HTTP/1.1 upgrades (such as WebSockets) work.
	TLSConfig *tls.Config
	// FromEnv reads $AX_ROUTER_URL (when RouterURL and Context are empty) and
	// $AX_SYSTEM_NAMESPACE (when Namespace is empty).
	FromEnv bool
}

// Router reaches an AX task's port 80 through Substrate's atenet-router over
// mTLS, injecting the ate-target-actor routing header on each request.
//
// Call Close when finished to close idle connections and stop any port-forward
// started by DialRouter.
type Router struct {
	baseURL   string
	targetURL *url.URL
	tlsConfig *tls.Config
	transport *http.Transport

	closeOnce sync.Once
	cleanup   func()
}

// DialRouter resolves atenet-router's address and mTLS credentials according to
// opts and returns a Router ready to proxy HTTP and WebSocket traffic to task
// actors.
//
// Cancelling ctx aborts an in-flight dial or port-forward startup; once
// DialRouter returns, any port-forward it started stays alive until Router.Close
// is called.
func DialRouter(ctx context.Context, opts RouterOptions) (*Router, error) {
	ns := opts.Namespace
	if ns == "" && opts.FromEnv {
		ns = os.Getenv("AX_SYSTEM_NAMESPACE")
	}
	if ns == "" {
		ns = v1alpha1.DefaultSystemNamespace
	}

	sa := opts.ServiceAccount
	if sa == "" {
		sa = defaultRouterServiceAccount
	}

	rawURL := opts.RouterURL
	if rawURL == "" && opts.FromEnv && opts.Context == "" {
		rawURL = os.Getenv("AX_ROUTER_URL")
	}
	rawURL = strings.TrimRight(rawURL, "/")

	var (
		targetURL *url.URL
		tlsCfg    *tls.Config
		cleanup   func()
	)

	if rawURL != "" {
		u, err := parseRouterURL(rawURL)
		if err != nil {
			return nil, err
		}
		targetURL = u
		switch {
		case opts.TLSConfig != nil:
			tlsCfg = http1TLSConfig(opts.TLSConfig)
		case strings.EqualFold(u.Scheme, "https"):
			cfg, err := tunnel.RouterTLSConfig(ctx, nil, opts.Context, ns, sa)
			if err != nil {
				return nil, fmt.Errorf("configuring router mTLS: %w", err)
			}
			tlsCfg = http1TLSConfig(cfg)
		}
	} else {
		ctxName, err := tunnel.CurrentContext(opts.Context)
		if err != nil || ctxName == "" {
			return nil, ErrNoContext
		}
		if opts.TLSConfig != nil {
			tlsCfg = http1TLSConfig(opts.TLSConfig)
		} else {
			cfg, err := tunnel.RouterTLSConfig(ctx, nil, ctxName, ns, sa)
			if err != nil {
				return nil, fmt.Errorf("configuring router mTLS: %w", err)
			}
			tlsCfg = http1TLSConfig(cfg)
		}

		// Keep the port-forward alive after ctx is cancelled once dialing
		// succeeds, while still honouring ctx cancellation during startup.
		pfCtx, pfCancel := context.WithCancel(context.Background())
		stopCancel := context.AfterFunc(ctx, pfCancel)
		localPort, pfCleanup, err := tunnel.PortForward(pfCtx, nil, ctxName, ateSystemNamespace, atenetRouterService, atenetRouterHTTPSPort)
		if !stopCancel() {
			if pfCleanup != nil {
				pfCleanup()
			}
			pfCancel()
			if err == nil {
				err = ctx.Err()
			}
			return nil, fmt.Errorf("establishing port-forward to atenet-router: %w", err)
		}
		if err != nil {
			pfCancel()
			return nil, fmt.Errorf("establishing port-forward to atenet-router: %w", err)
		}
		cleanup = func() {
			pfCleanup()
			pfCancel()
		}
		rawURL = fmt.Sprintf("https://127.0.0.1:%d", localPort)
		targetURL, err = url.Parse(rawURL)
		if err != nil {
			cleanup()
			return nil, err
		}
	}

	// atenet-router's Envoy HTTPS listener advertises ALPN ["h2", "http/1.1"]
	// with CodecType AUTO and websocket upgrades enabled. Pinning the client
	// transport to HTTP/1.1 keeps both streaming HTTP and HTTP/1.1 101
	// Switching Protocols upgrades (WebSockets) working end-to-end.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ForceAttemptHTTP2 = false
	transport.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
	if tlsCfg != nil {
		transport.TLSClientConfig = tlsCfg.Clone()
	}

	return &Router{
		baseURL:   rawURL,
		targetURL: targetURL,
		tlsConfig: tlsCfg,
		transport: transport,
		cleanup:   cleanup,
	}, nil
}

// BaseURL returns the resolved base URL of atenet-router, with no trailing
// slash.
func (r *Router) BaseURL() string {
	return r.baseURL
}

// TLSConfig returns a copy of the router's TLS configuration, or nil if the
// router is configured for plain HTTP.
func (r *Router) TLSConfig() *tls.Config {
	if r.tlsConfig == nil {
		return nil
	}
	return r.tlsConfig.Clone()
}

// RoundTripper returns an http.RoundTripper that routes requests to
// atespace/actor through atenet-router over mTLS by setting the
// ate-target-actor header. An empty atespace defaults to "default".
func (r *Router) RoundTripper(atespace, actor string) http.RoundTripper {
	return &actorRoundTripper{
		base:        r.transport,
		targetActor: formatTargetActor(atespace, actor),
	}
}

// HTTPClient returns an *http.Client configured with RoundTripper(atespace,
// actor). It sets no client-level Timeout so callers can stream responses and
// control deadlines per request via context.
func (r *Router) HTTPClient(atespace, actor string) *http.Client {
	return &http.Client{
		Transport: r.RoundTripper(atespace, actor),
	}
}

// OpenLocalProxy starts a loopback-only HTTP server on 127.0.0.1:0 that
// reverse-proxies both streaming HTTP and WebSocket / HTTP 101 Upgrade requests
// to atespace/actor through atenet-router over mTLS.
//
// The proxy stops when closeFn is called or when ctx is cancelled.
func (r *Router) OpenLocalProxy(ctx context.Context, atespace, actor string) (baseURL string, closeFn func(), err error) {
	if actor == "" {
		return "", nil, errors.New("actor name is required")
	}
	var lc net.ListenConfig
	lis, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, fmt.Errorf("listening on loopback: %w", err)
	}

	proxyCtx, cancelProxy := context.WithCancel(ctx)
	target := r.targetURL
	targetActor := formatTargetActor(atespace, actor)
	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			// atenet-router routes solely by ate-target-actor and leaves Host
			// intact for the application inside the task container.
			pr.Out.Host = pr.In.Host
			pr.Out.Header.Set(targetActorHeader, targetActor)
		},
		Transport:     r.transport,
		FlushInterval: -1,
	}

	srv := &http.Server{
		Handler: proxy,
		BaseContext: func(net.Listener) context.Context {
			return proxyCtx
		},
	}

	var closeOnce sync.Once
	closeServer := func() {
		closeOnce.Do(func() {
			cancelProxy()
			_ = srv.Close()
		})
	}
	stopWatch := context.AfterFunc(ctx, closeServer)
	closeFn = func() {
		stopWatch()
		closeServer()
	}

	go func() {
		_ = srv.Serve(lis)
	}()

	return "http://" + lis.Addr().String(), closeFn, nil
}

// Close closes idle transport connections and terminates any port-forward
// started by DialRouter. It is safe to call more than once.
func (r *Router) Close() error {
	r.closeOnce.Do(func() {
		if r.transport != nil {
			r.transport.CloseIdleConnections()
		}
		if r.cleanup != nil {
			r.cleanup()
		}
	})
	return nil
}

type actorRoundTripper struct {
	base        http.RoundTripper
	targetActor string
}

func (t *actorRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header.Set(targetActorHeader, t.targetActor)
	return t.base.RoundTrip(clone)
}

func formatTargetActor(atespace, actor string) string {
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	return atespace + "/" + actor
}

func http1TLSConfig(cfg *tls.Config) *tls.Config {
	c := cfg.Clone()
	c.NextProtos = []string{"http/1.1"}
	return c
}

func parseRouterURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid router URL %q: %w", raw, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid router URL %q: must include http:// or https:// scheme and host", raw)
	}
	return u, nil
}
