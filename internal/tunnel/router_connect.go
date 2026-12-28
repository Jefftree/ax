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

package tunnel

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// RouterConnectPort is atenet-router's CONNECT-TLS Service port for reaching
	// non-default actor ports.
	RouterConnectPort = 8444

	// TargetActorHeader is the routing header atenet-router reads to select the
	// target actor (<atespace>/<actor>).
	TargetActorHeader = "ate-target-actor"

	routerConnectDialTimeout = 30 * time.Second
)

// ConnectRejectedError reports a non-2xx HTTP response to the router CONNECT
// handshake. Callers can inspect StatusCode to distinguish permanent rejections
// (4xx, such as hitting a non-CONNECT :443 listener or failing authz) from
// transient router failures (5xx).
type ConnectRejectedError struct {
	Destination string
	StatusCode  int
	Status      string
	Message     string
}

func (e *ConnectRejectedError) Error() string {
	return fmt.Sprintf("router rejected CONNECT to %s with %s: %s", e.Destination, e.Status, e.Message)
}

// DialRouterConnect opens an HTTP/1.1 CONNECT tunnel through atenet-router at
// routerAddr to port on targetActor ("<atespace>/<actor>").
//
// Scheme handling:
//   - "https://..." always wraps the outer connection in TLS (using tlsCfg or a
//     default TLS 1.2+ config).
//   - "http://..." dials plaintext TCP (ignoring tlsCfg).
//   - A bare host:port uses TLS when tlsCfg is non-nil and plaintext otherwise.
//
// Inside the established tunnel, the caller speaks plaintext HTTP/1.1 or h2c
// directly to the actor port.
func DialRouterConnect(ctx context.Context, routerAddr string, tlsCfg *tls.Config, targetActor string, port int) (net.Conn, error) {
	if port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid target port %d", port)
	}
	addr, useTLS, err := parseRouterConnectAddr(routerAddr, tlsCfg != nil)
	if err != nil {
		return nil, err
	}

	dialer := &net.Dialer{Timeout: routerConnectDialTimeout}
	rawConn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("connecting to router CONNECT listener %s: %w", addr, err)
	}

	conn := rawConn
	if useTLS {
		var cfg *tls.Config
		if tlsCfg != nil {
			cfg = tlsCfg.Clone()
		} else {
			cfg = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		// atenet-router's CONNECT-TLS listener offers no ALPN and expects
		// HTTP/1.1 CONNECT; clear any ALPN (such as h2) from shared configs.
		cfg.NextProtos = nil
		if cfg.ServerName == "" && !cfg.InsecureSkipVerify {
			if host, _, err := net.SplitHostPort(addr); err == nil {
				cfg.ServerName = host
			}
		}
		tlsConn := tls.Client(rawConn, cfg)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = rawConn.Close()
			return nil, fmt.Errorf("TLS handshake with router CONNECT listener %s: %w", addr, err)
		}
		conn = tlsConn
	}

	stopOnCancel := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopOnCancel()

	actorHost := "actor"
	if _, name, ok := strings.Cut(targetActor, "/"); ok && name != "" {
		actorHost = name
	} else if targetActor != "" {
		actorHost = targetActor
	}
	destination := net.JoinHostPort(actorHost, strconv.Itoa(port))

	header := http.Header{}
	if targetActor != "" {
		// Preserve exact lowercase header key to match Substrate's ateclient.
		header[TargetActorHeader] = []string{targetActor}
	}
	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Host: destination},
		Host:   destination,
		Header: header,
	}
	if err := req.Write(conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("writing CONNECT request for %s: %w", destination, err)
	}

	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, req)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("reading CONNECT response for %s: %w", destination, err)
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		_ = resp.Body.Close()
		_ = conn.Close()
		message := strings.TrimSpace(string(body))
		if message == "" {
			message = resp.Status
		}
		return nil, &ConnectRejectedError{
			Destination: destination,
			StatusCode:  resp.StatusCode,
			Status:      resp.Status,
			Message:     message,
		}
	}
	if !stopOnCancel() {
		_ = conn.Close()
		return nil, ctx.Err()
	}

	return &bufferedConn{Conn: conn, reader: reader}, nil
}

func parseRouterConnectAddr(raw string, defaultTLS bool) (addr string, useTLS bool, err error) {
	if raw == "" {
		return "", false, fmt.Errorf("router address is empty")
	}
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil {
			return "", false, fmt.Errorf("parsing router address %q: %w", raw, err)
		}
		if u.Host == "" {
			return "", false, fmt.Errorf("router address %q has no host", raw)
		}
		switch u.Scheme {
		case "https":
			useTLS = true
			if u.Port() == "" {
				addr = net.JoinHostPort(u.Hostname(), strconv.Itoa(RouterConnectPort))
			} else {
				addr = u.Host
			}
		case "http":
			useTLS = false
			if u.Port() == "" {
				addr = net.JoinHostPort(u.Hostname(), "80")
			} else {
				addr = u.Host
			}
		default:
			return "", false, fmt.Errorf("unsupported router scheme %q in %q", u.Scheme, raw)
		}
		return addr, useTLS, nil
	}
	return raw, defaultTLS, nil
}

// bufferedConn recovers any bytes bufio.Reader buffered past the CONNECT
// response headers so subsequent reads on the tunnel never drop data.
type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

func (c *bufferedConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}
