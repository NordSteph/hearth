// Пакет internal/discovery provides liveness probes for agent auto-discovery:
// Hermes Agent (HTTP /health) and OpenClaw Gateway (WebSocket handshake).
package discovery

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const shortTimeout = 250 * time.Millisecond

// 1. /health -> 200: alive, latency > 0.
func TestProbeHTTPHealthOK(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()

	res := ProbeHTTPHealth(context.Background(), srv.URL, 2*time.Second)
	if !res.Alive {
		t.Fatalf("expected alive, got dead: %v", res.Err)
	}
	if res.Err != nil {
		t.Fatalf("expected nil Err for alive probe, got %v", res.Err)
	}
	if res.Latency <= 0 {
		t.Fatalf("expected latency > 0, got %v", res.Latency)
	}
}

// 2. /health -> 500: dead, Err != nil.
func TestProbeHTTPHealth500(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	res := ProbeHTTPHealth(context.Background(), srv.URL, 2*time.Second)
	if res.Alive {
		t.Fatal("expected dead on 500")
	}
	if res.Err == nil {
		t.Fatal("expected Err != nil on 500")
	}
}

// 3. Endpoint returns 404 (path does not exist): dead.
func TestProbeHTTPHealth404(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer srv.Close()

	res := ProbeHTTPHealth(context.Background(), srv.URL, 2*time.Second)
	if res.Alive {
		t.Fatal("expected dead on 404")
	}
	if res.Err == nil {
		t.Fatal("expected Err != nil on 404")
	}
}

// 4. Dead address (closed port): dead without panic.
func TestProbeHTTPHealthDeadAddress(t *testing.T) {
	res := ProbeHTTPHealth(context.Background(), "http://127.0.0.1:1", shortTimeout)
	if res.Alive {
		t.Fatal("expected dead for closed port")
	}
	if res.Err == nil {
		t.Fatal("expected Err != nil for closed port")
	}
}

// 5. WS: server accepts the upgrade and closes immediately: alive.
func TestProbeWSUpgradeOK(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		_ = conn.Close()
	}))
	defer srv.Close()

	res := ProbeWS(context.Background(), wsBase(srv.URL), 2*time.Second)
	if !res.Alive {
		t.Fatalf("expected alive after successful upgrade: %v", res.Err)
	}
	if res.Err != nil {
		t.Fatalf("expected nil Err, got %v", res.Err)
	}
	if res.Latency <= 0 {
		t.Fatalf("expected latency > 0, got %v", res.Latency)
	}
}

// 6. WS: server answers 400 to the upgrade: dead.
func TestProbeWSHandshake400(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not a websocket endpoint", http.StatusBadRequest)
	}))
	defer srv.Close()

	res := ProbeWS(context.Background(), wsBase(srv.URL), 2*time.Second)
	if res.Alive {
		t.Fatal("expected dead on 400 handshake")
	}
	if res.Err == nil {
		t.Fatal("expected Err != nil on 400 handshake")
	}
}

// 7. Discover: mix of live HTTP and dead WS: only live ones returned, order preserved.
func TestDiscoverMixed(t *testing.T) {
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer live.Close()

	deadWS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusBadRequest)
	}))
	defer deadWS.Close()

	targets := []Target{
		{Type: "hermes", Name: "alpha", BaseURL: live.URL},
		{Type: "openclaw", Name: "beta", BaseURL: wsBase(deadWS.URL)},
		{Type: "hermes", Name: "gamma", BaseURL: live.URL},
	}

	got := Discover(context.Background(), targets, 2*time.Second)
	if len(got) != 2 {
		t.Fatalf("expected 2 discovered agents, got %d: %+v", len(got), got)
	}
	if got[0].Name != "alpha" || got[1].Name != "gamma" {
		t.Fatalf("order not preserved: %+v", got)
	}
	for _, a := range got {
		if a.Type != "hermes" {
			t.Fatalf("unexpected type %q in result", a.Type)
		}
	}
}

// 8a. Context cancel (before probe): dead for both HTTP and WS probes.
func TestProbeContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	httpRes := ProbeHTTPHealth(ctx, "http://127.0.0.1:1", shortTimeout)
	if httpRes.Alive {
		t.Fatal("expected dead for canceled context (HTTP)")
	}
	if !errors.Is(httpRes.Err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", httpRes.Err)
	}

	wsRes := ProbeWS(ctx, "ws://127.0.0.1:1", shortTimeout)
	if wsRes.Alive {
		t.Fatal("expected dead for canceled context (WS)")
	}
	if wsRes.Err == nil {
		t.Fatal("expected Err != nil for canceled context (WS)")
	}
}

// 8b. Cancel during an in-flight dial: returns promptly, no goroutine leaks.
// Note: the blocking handler is released and the server closed BEFORE any
// assertion, so a failed check can never deadlock srv.Close().
func TestProbeWSCancelDuringDial(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-block // never answer the handshake until released
	}))

	before := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	res := ProbeWS(ctx, wsBase(srv.URL), 5*time.Second)
	elapsed := time.Since(start)

	// Release the handler and close the server first (order matters:
	// srv.Close() waits for in-flight requests, so it must not run while
	// the handler is blocked).
	close(block)
	srv.Close()
	time.Sleep(300 * time.Millisecond)

	if res.Alive {
		t.Fatal("expected dead after cancel during dial")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("cancel not honored promptly: %v", elapsed)
	}
	if after := runtime.NumGoroutine(); after > before+1 {
		t.Fatalf("possible goroutine leak: before=%d after=%d", before, after)
	}
}

// wsBase converts an httptest http(s) URL to the ws(s) scheme.
func wsBase(httpURL string) string {
	return "ws" + strings.TrimPrefix(httpURL, "http")
}