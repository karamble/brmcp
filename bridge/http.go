// Copyright (c) 2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package bridge

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Handler returns the bridge's HTTP surface: constant-time bearer auth against
// the stored hash (with no token stored nothing authorizes), the
// /mcp/<64-hex-uid> path gate (404 for
// malformed or non-allowlisted uids), and the streamable-HTTP MCP proxy.
// While the bridge is disabled it answers 404 to everything. Hosts that
// mount the handler themselves own the listener lifecycle, including
// severing long-lived streams when the token changes.
func (b *Bridge) Handler() http.Handler {
	mcpHandler := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		uid := strings.ToLower(strings.TrimPrefix(r.URL.Path, "/mcp/"))
		srv, err := b.proxyServerFor(uid)
		if err != nil {
			// Unreachable after the middleware preflight; kept as a
			// backstop so the handshake stays valid.
			b.log.Warnf("proxy for %s: %v", uid, err)
			return mcp.NewServer(&mcp.Implementation{Name: b.cfg.Name, Version: "0"}, nil)
		}
		return srv
	}, &mcp.StreamableHTTPOptions{
		// Stateless serves both protocol generations - pre-2026-07-28
		// agents get their session state synthesized per request - and,
		// unlike the stateful mode, cannot accumulate a server session
		// per server/discover probe.
		Stateless: true,
		// On the 2026-07-28 wire the POST is the whole call lifecycle:
		// when the agent disconnects, stop waiting on approval and
		// settlement instead of serving a response nobody reads.
		PropagateRequestCancellation: true,
		// The BR wire carries up to wire.MaxParts chunks (~12.8 MiB) per
		// message; the SDK's 4 MiB default would 413 argument payloads
		// the transport itself accepts. The listener is loopback with
		// bearer auth, not an open ingress.
		MaxRequestBodyBytes: 16 << 20,
	})
	return b.authMiddleware(mcpHandler)
}

func (b *Bridge) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		enabled := b.settings.Enabled
		want, hasToken := b.tokenHash, b.hasToken
		ipPrefixes := b.ipPrefixes
		b.mu.Unlock()
		if !enabled {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		// Only the hash is held, so the presented bearer is hashed and the
		// digests compared. With no token stored nothing can authorize.
		got := sha256.Sum256([]byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")))
		if !hasToken || subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if !remoteIPAllowed(ipPrefixes, r.RemoteAddr) {
			// Byte-identical to the bad-token response above so a caller
			// from a non-allowed address cannot learn that the token is
			// valid. Remembered so the host's dashboard can offer the
			// observed address for allowing.
			b.mu.Lock()
			b.lastDenied = &DeniedAttempt{IP: deniedIP(r.RemoteAddr), At: b.clk.Now()}
			b.mu.Unlock()
			b.log.Warnf("denied request from %s: not in allowed_ips", r.RemoteAddr)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		b.mu.Lock()
		b.lastDenied = nil
		b.mu.Unlock()
		uid := strings.ToLower(strings.TrimPrefix(r.URL.Path, "/mcp/"))
		if !uidRe.MatchString(uid) || !b.botAllowed(uid) {
			http.Error(w, "unknown bot", http.StatusNotFound)
			return
		}
		// Building (or fetching) the proxy up front turns an unreachable
		// bot into a clean 503 instead of a hollow MCP handshake the agent
		// would cache as an empty tool list.
		if _, err := b.proxyServerFor(uid); err != nil {
			b.log.Warnf("proxy for %s: %v", uid, err)
			http.Error(w, "bot unavailable", http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ListenAddr reports the owned listener's bound address, or nil when the
// bridge is not listening (disabled, Handler-only mode, or a bind failure).
func (b *Bridge) ListenAddr() net.Addr {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lnAddr
}

func (b *Bridge) startListenerLocked() error {
	var tlsCfg *tls.Config
	if b.settings.TLS {
		kp, _, _, err := ensureCert(b.certPath(), b.keyPath(), b.settings.TLSHosts, false, b.clk.Now())
		if err != nil {
			return fmt.Errorf("TLS certificate: %w", err)
		}
		tlsCfg = &tls.Config{Certificates: []tls.Certificate{kp}, MinVersion: tls.VersionTLS12}
	}
	ln, err := net.Listen("tcp", b.cfg.ListenAddr)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler: b.Handler(),
		// No read/write deadlines: calls legitimately block for relay
		// round trips and approval decisions. Only the header read is
		// bounded.
		ReadHeaderTimeout: 15 * time.Second,
		TLSConfig:         tlsCfg,
	}
	b.httpSrv = srv
	b.lnAddr = ln.Addr()
	scheme := "http"
	if tlsCfg != nil {
		scheme = "https"
	}
	b.log.Infof("listener on %s://%s (streamable HTTP, bearer auth)", scheme, ln.Addr())
	go func() {
		var err error
		if tlsCfg != nil {
			err = srv.ServeTLS(ln, "", "")
		} else {
			err = srv.Serve(ln)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			b.log.Errorf("listener: %v", err)
		}
	}()
	return nil
}

func (b *Bridge) stopListenerLocked() {
	srv := b.httpSrv
	b.httpSrv = nil
	b.lnAddr = nil
	if srv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	b.log.Infof("listener stopped")
}
