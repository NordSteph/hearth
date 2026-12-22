// Package discovery provides liveness probes for agent auto-discovery.
//
// Two probe kinds are supported:
//
//   - Hermes Agent: HTTP GET <baseURL>/health, alive only on 200.
//   - OpenClaw Gateway: WebSocket handshake on ws://...; alive if the
//     server completes the upgrade (HTTP 101). Any HTTP error status
//     (4xx/5xx) or dial failure means dead: the port is either free or
//     occupied by a non-gateway server.
//
// The WS probe is conservative by design: if a gateway requires
// authentication before the upgrade, it may answer 4xx and be reported
// dead (false negative). This is accepted for v1.0; the OpenClaw gateway
// on loopback answers hello-ok for a valid connect frame instead of 4xx.
//
// The package knows nothing about tokens and never logs secrets.
package discovery

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// DefaultTimeout is used when the caller passes timeout <= 0.
const DefaultTimeout = 1500 * time.Millisecond

// Target describes one agent to probe.
type Target struct {
	Type    string // "hermes" | "openclaw"
	Name    string
	BaseURL string // http://... for hermes, ws://... for openclaw
}

// DiscoveredAgent is a target that answered the liveness probe.
type DiscoveredAgent struct {
	Type    string
	Name    string
	BaseURL string
}

// ProbeResult is the outcome of a single probe.
type ProbeResult struct {
	Alive   bool
	Latency time.Duration
	Err     error // normalized reason (nil if alive)
}

// ProbeHTTPHealth probes GET <baseURL>/health; alive only on HTTP 200.
// 4xx/5xx, network errors and timeouts report dead with a normalized Err.
// The response body is drained via io.Discard, never buffered fully.
func ProbeHTTPHealth(ctx context.Context, baseURL string, timeout time.Duration) ProbeResult {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	start := time.Now()

	healthURL := strings.TrimRight(baseURL, "/") + "/health"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, healthURL, nil)
	if err != nil {
		return ProbeResult{Latency: time.Since(start), Err: fmt.Errorf("invalid health URL %q: %w", healthURL, err)}
	}

	client := &http.Client{Timeout: timeout}
	resp, err := client.Do(req)
	if err != nil {
		return ProbeResult{Latency: time.Since(start), Err: normalizeErr(healthURL, timeout, err)}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode != http.StatusOK {
		return ProbeResult{
			Latency: time.Since(start),
			Err:     fmt.Errorf("health probe %s: unexpected status %s", healthURL, resp.Status),
		}
	}
	return ProbeResult{Alive: true, Latency: time.Since(start)}
}

// ProbeWS probes a WebSocket endpoint; alive if the upgrade succeeds
// (HTTP 101). A 4xx/5xx handshake response, dial timeout or connection
// refused report dead. The connection is closed immediately after a
// successful upgrade.
func ProbeWS(ctx context.Context, wsURL string, timeout time.Duration) ProbeResult {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	start := time.Now()

	dialer := &websocket.Dialer{HandshakeTimeout: timeout}
	type dialOutcome struct {
		conn *websocket.Conn
		resp *http.Response
		err  error
	}
	// gorilla's DialContext only honors ctx for the TCP dial, not for the
	// handshake read; run it in a goroutine so ctx cancellation is honored
	// at any stage. The channel is unbuffered: the send completes only when
	// the select below receives it; if ctx is canceled first, the goroutine
	// closes the dial result itself, so the connection never leaks.
	out := make(chan dialOutcome)
	go func() {
		conn, resp, err := dialer.DialContext(ctx, wsURL, nil)
		select {
		case out <- dialOutcome{conn: conn, resp: resp, err: err}:
		case <-ctx.Done():
			closeDialOutcome(conn, resp)
		}
	}()

	select {
	case <-ctx.Done():
		return ProbeResult{Latency: time.Since(start), Err: normalizeErr(wsURL, timeout, ctx.Err())}
	case o := <-out:
		if o.err != nil {
			if o.conn != nil {
				_ = o.conn.Close()
			}
			if o.resp != nil {
				// Server answered with an HTTP error status: not a gateway
				// (or a closed endpoint). Drain and close the body.
				_, _ = io.Copy(io.Discard, o.resp.Body)
				o.resp.Body.Close()
				return ProbeResult{
					Latency: time.Since(start),
					Err:     fmt.Errorf("ws probe %s: server answered %s, not a websocket gateway", wsURL, o.resp.Status),
				}
			}
			return ProbeResult{Latency: time.Since(start), Err: normalizeErr(wsURL, timeout, o.err)}
		}
		_ = o.conn.Close()
		return ProbeResult{Alive: true, Latency: time.Since(start)}
	}
}

// Discover probes all targets in parallel and returns only the alive ones,
// preserving the original target order. timeout <= 0 falls back to
// DefaultTimeout (1500ms).
func Discover(ctx context.Context, targets []Target, timeout time.Duration) []DiscoveredAgent {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	results := make([]ProbeResult, len(targets))

	var wg sync.WaitGroup
	for i, t := range targets {
		wg.Add(1)
		go func(i int, t Target) {
			defer wg.Done()
			switch t.Type {
			case "openclaw":
				results[i] = ProbeWS(ctx, t.BaseURL, timeout)
			default: // "hermes" and anything else: HTTP health probe
				results[i] = ProbeHTTPHealth(ctx, t.BaseURL, timeout)
			}
		}(i, t)
	}
	wg.Wait()

	alive := make([]DiscoveredAgent, 0, len(targets))
	for i, t := range targets {
		if results[i].Alive {
			alive = append(alive, DiscoveredAgent{Type: t.Type, Name: t.Name, BaseURL: t.BaseURL})
		}
	}
	return alive
}

// closeDialOutcome releases the resources of a dial result that nobody will
// read anymore (ctx canceled): the connection and the HTTP response body.
func closeDialOutcome(conn *websocket.Conn, resp *http.Response) {
	if conn != nil {
		_ = conn.Close()
	}
	if resp != nil && resp.Body != nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
}

// normalizeErr converts transport errors into readable, context-bound messages.
// timeout is the effective probe timeout reported in timeout errors (the
// caller's value, not the DefaultTimeout constant — review T1 M1).
func normalizeErr(target string, timeout time.Duration, err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		err = urlErr.Err
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return fmt.Errorf("probe %s: timeout after %v", target, timeout)
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("probe %s: %w", target, err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("probe %s: %w", target, err)
	}
	return fmt.Errorf("probe %s: %w", target, err)
}
