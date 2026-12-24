package hermesgw

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// staticAttacher is a test Attacher that returns a fixed AttachInfo.
type staticAttacher struct {
	mu    sync.Mutex
	info  *AttachInfo
	err   error
	calls int
}

func (a *staticAttacher) Attach(context.Context) (*AttachInfo, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	if a.err != nil {
		return nil, a.err
	}
	return a.info, nil
}

func (a *staticAttacher) callCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls
}

// fakeGateway serves one WebSocket connection per request and runs h on it.
type fakeGateway struct {
	srv  *httptest.Server
	up   websocket.Upgrader
	mu   sync.Mutex
	h    func(ws *websocket.Conn)
	seen []string // request subprotocols, one entry per upgrade
}

func newFakeGateway(t *testing.T, h func(ws *websocket.Conn)) *fakeGateway {
	t.Helper()
	fg := &fakeGateway{up: websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}}
	fg.h = h
	fg.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fg.mu.Lock()
		fg.seen = append(fg.seen, strings.Join(r.Header.Values("Sec-Websocket-Protocol"), ", "))
		fg.mu.Unlock()
		ws, err := fg.up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		fg.mu.Lock()
		h := fg.h
		fg.mu.Unlock()
		h(ws)
	}))
	t.Cleanup(fg.srv.Close)
	return fg
}

func (fg *fakeGateway) setHandler(h func(ws *websocket.Conn)) {
	fg.mu.Lock()
	fg.h = h
	fg.mu.Unlock()
}

func (fg *fakeGateway) url() string {
	return "ws" + strings.TrimPrefix(fg.srv.URL, "http") + "/api/ws"
}

func attacherFor(fg *fakeGateway, ticket string) *staticAttacher {
	return &staticAttacher{info: &AttachInfo{URL: fg.url(), Ticket: ticket, Protocol: "hermes-gateway-v1"}}
}

func rpcFrame(id int, method string, params any) []byte {
	frame := map[string]any{"jsonrpc": "2.0", "id": id, "method": method}
	if params != nil {
		frame["params"] = params
	}
	data, _ := json.Marshal(frame)
	return data
}

func TestClientPing(t *testing.T) {
	fg := newFakeGateway(t, func(ws *websocket.Conn) {
		defer ws.Close()
		for {
			var frame struct {
				ID     int    `json:"id"`
				Method string `json:"method"`
			}
			if err := ws.ReadJSON(&frame); err != nil {
				return
			}
			if frame.Method == "ping" {
				_ = ws.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": frame.ID, "result": map[string]any{"pong": true}})
			}
		}
	})
	c, err := NewClient(ClientConfig{Attacher: attacherFor(fg, "tok1"), RPCTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	res, err := c.Call(context.Background(), "ping", map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		Pong bool `json:"pong"`
	}
	if err := json.Unmarshal(res, &out); err != nil {
		t.Fatal(err)
	}
	if !out.Pong {
		t.Fatalf("pong = %v, want true", out.Pong)
	}
}

func TestClientSendsTicketSubprotocol(t *testing.T) {
	fg := newFakeGateway(t, func(ws *websocket.Conn) {
		defer ws.Close()
		var frame struct {
			ID     int    `json:"id"`
			Method string `json:"method"`
		}
		if err := ws.ReadJSON(&frame); err != nil {
			return
		}
		_ = ws.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": frame.ID, "result": map[string]any{"pong": true}})
	})
	c, err := NewClient(ClientConfig{Attacher: attacherFor(fg, "sectret-ticket"), RPCTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Call(context.Background(), "ping", nil); err != nil {
		t.Fatal(err)
	}
	fg.mu.Lock()
	defer fg.mu.Unlock()
	if len(fg.seen) == 0 {
		t.Fatal("no upgrade seen")
	}
	joined := fg.seen[0]
	if !strings.Contains(joined, "hermes-gateway-v1") {
		t.Errorf("subprotocols %q missing hermes-gateway-v1", joined)
	}
	if !strings.Contains(joined, "hermes-gateway-ticket.sectret-ticket") {
		t.Errorf("subprotocols %q missing ticket subprotocol", joined)
	}
}

func TestClientReattachesAfterDrop(t *testing.T) {
	var mu sync.Mutex
	conns := 0
	fg := newFakeGateway(t, func(ws *websocket.Conn) {
		mu.Lock()
		conns++
		first := conns == 1
		mu.Unlock()
		defer ws.Close()
		for {
			var frame struct {
				ID     int    `json:"id"`
				Method string `json:"method"`
			}
			if err := ws.ReadJSON(&frame); err != nil {
				return
			}
			_ = ws.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": frame.ID, "result": map[string]any{"pong": true}})
			if first {
				// Drop the first connection after answering; the client
				// must re-attach for the next call.
				_ = ws.Close()
				return
			}
		}
	})
	att := attacherFor(fg, "tok2")
	c, err := NewClient(ClientConfig{Attacher: att, RPCTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Call(context.Background(), "ping", nil); err != nil {
		t.Fatal(err)
	}
	// Give the pump a moment to notice the closed connection.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		lc := c.current()
		if lc == nil || lc.dead() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := c.Call(context.Background(), "ping", nil); err != nil {
		t.Fatalf("second call after drop: %v", err)
	}
	if att.callCount() != 2 {
		t.Errorf("attach calls = %d, want 2", att.callCount())
	}
}

func TestClientEventRouting(t *testing.T) {
	fg := newFakeGateway(t, func(ws *websocket.Conn) {
		defer ws.Close()
		// The real gateway pushes events only after activity (resume +
		// submit); here we wait briefly so the client subscription is
		// registered, then push one event per session.
		time.Sleep(200 * time.Millisecond)
		_ = ws.WriteJSON(map[string]any{
			"jsonrpc": "2.0", "method": "event",
			"params": map[string]any{
				"type": "message.delta", "session_id": "sess-1", "admission_id": "adm-1",
				"payload": map[string]any{"text": "Hi"},
			},
		})
		_ = ws.WriteJSON(map[string]any{
			"jsonrpc": "2.0", "method": "event",
			"params": map[string]any{
				"type": "message.delta", "session_id": "sess-2",
				"payload": map[string]any{"text": "other"},
			},
		})
		// Keep the connection alive until the test ends.
		for {
			var frame json.RawMessage
			if err := ws.ReadJSON(&frame); err != nil {
				return
			}
		}
	})
	c, err := NewClient(ClientConfig{Attacher: attacherFor(fg, "tok3"), RPCTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	sub, err := c.Subscribe(context.Background(), "sess-1")
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ev, err := sub.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Type != "message.delta" || ev.SessionID != "sess-1" || ev.AdmissionID != "adm-1" {
		t.Fatalf("event = %+v", ev)
	}
	var payload struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(ev.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Text != "Hi" {
		t.Errorf("payload text = %q, want Hi", payload.Text)
	}
	// The other-session event must not arrive on this subscription.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel2()
	if ev2, err := sub.Next(ctx2); err == nil {
		t.Fatalf("unexpected event on sess-1 subscription: %+v", ev2)
	}
}

func TestClientRPCError(t *testing.T) {
	fg := newFakeGateway(t, func(ws *websocket.Conn) {
		defer ws.Close()
		var frame struct {
			ID     int    `json:"id"`
			Method string `json:"method"`
		}
		if err := ws.ReadJSON(&frame); err != nil {
			return
		}
		_ = ws.WriteJSON(map[string]any{
			"jsonrpc": "2.0", "id": frame.ID,
			"error": map[string]any{"code": -32602, "message": "invalid params"},
		})
	})
	c, err := NewClient(ClientConfig{Attacher: attacherFor(fg, "tok4"), RPCTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, err = c.Call(context.Background(), "session.list", nil)
	if err == nil {
		t.Fatal("want error, got nil")
	}
	var rpcErr *RPCError
	if !asRPCError(err, &rpcErr) {
		t.Fatalf("error %v is not *RPCError", err)
	}
	if rpcErr.Code != -32602 || rpcErr.Message != "invalid params" {
		t.Errorf("rpc error = %+v", rpcErr)
	}
}

func TestClientAttachErrorPropagates(t *testing.T) {
	att := &staticAttacher{err: context.DeadlineExceeded}
	c, err := NewClient(ClientConfig{Attacher: att, RPCTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Call(context.Background(), "ping", nil); err == nil {
		t.Fatal("want attach error, got nil")
	}
}

func TestClientOverflowClosesSubscription(t *testing.T) {
	fg := newFakeGateway(t, func(ws *websocket.Conn) {
		defer ws.Close()
		// Wait for the subscription to register, then flood.
		time.Sleep(200 * time.Millisecond)
		for i := 0; i < subBufferSize+100; i++ {
			_ = ws.WriteJSON(map[string]any{
				"jsonrpc": "2.0", "method": "event",
				"params": map[string]any{
					"type": "message.delta", "session_id": "sess-1",
					"payload": map[string]any{"text": "x"},
				},
			})
		}
		for {
			var frame json.RawMessage
			if err := ws.ReadJSON(&frame); err != nil {
				return
			}
		}
	})
	c, err := NewClient(ClientConfig{Attacher: attacherFor(fg, "tok5"), RPCTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	sub, err := c.Subscribe(context.Background(), "sess-1")
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	// Wait for the pump to deliver the entire flood (overflow happens
	// when the 513th event arrives and the buffer is full).
	deadline := time.Now().Add(5 * time.Second)
	for {
		sub.mu.Lock()
		closed := sub.closedFlag
		sub.mu.Unlock()
		if closed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("overflow never happened: subscription not closed after 5s")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Now Next must return errStreamClosed.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := sub.Next(ctx); err == nil {
		t.Fatal("want overflow error, got nil")
	} else if !errors.Is(err, errStreamClosed) {
		t.Fatalf("err = %v, want errStreamClosed", err)
	}
}
