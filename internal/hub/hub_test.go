package hub

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/NordSteph/hearth/internal/adapter/mock"
	"github.com/NordSteph/hearth/internal/pairing"
	"github.com/NordSteph/hearth/internal/store"
)

// testEnv bundles the hub under test with its dependencies and a live
// WebSocket endpoint.
type testEnv struct {
	hub   *Hub
	store *store.Store
	pair  *pairing.Service
	wsURL string
	// publicAddr — host:port тестового сервера; в тестах играет роль
	// «публичного листенера» для Origin-проверки (Hearth v1, этап 2).
	publicAddr string
}

// publicAddrPort — порт из publicAddr.
func (e *testEnv) publicAddrPort() string {
	_, port, err := net.SplitHostPort(e.publicAddr)
	if err != nil {
		return e.publicAddr
	}
	return port
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	st, err := store.New(filepath.Join(t.TempDir(), "hearth-test.db"))
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	ps := pairing.New(st)
	reg := adapter.NewRegistry()
	reg.Register(mock.New())

	// Отложенный handler: порт httptest становится известен только после
	// запуска сервера, а хабу нужен PublicAddr для Origin-проверки.
	// Запросы приходят лишь после возврата newTestEnv; мьютекс даёт
	// отсутствие гонок под -race.
	var mu sync.Mutex
	var handler http.Handler
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		h := handler
		mu.Unlock()
		if h == nil {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	publicAddr := strings.TrimPrefix(srv.URL, "http://")
	h := New(HubConfig{Pair: ps, Registry: reg, Store: st, PublicAddr: publicAddr})
	mu.Lock()
	handler = h.Handler()
	mu.Unlock()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	return &testEnv{hub: h, store: st, pair: ps, wsURL: wsURL, publicAddr: publicAddr}
}

func dial(t *testing.T, env *testEnv) *websocket.Conn {
	t.Helper()
	// Hearth v1, этап 2: Origin-заголовок обязателен — собственный
	// loopback-адрес тестового сервера.
	hdr := http.Header{}
	hdr.Set("Origin", "http://"+env.publicAddr)
	c, _, err := websocket.DefaultDialer.Dial(env.wsURL, hdr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func sendMsg(t *testing.T, c *websocket.Conn, v any) {
	t.Helper()
	c.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := c.WriteJSON(v); err != nil {
		t.Fatalf("write: %v", err)
	}
}

// readMsg reads one JSON message and returns it as a generic map so that
// the frozen protocol field names are asserted independently of the
// implementation structs.
func readMsg(t *testing.T, c *websocket.Conn) map[string]any {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, data, err := c.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("unmarshal %q: %v", data, err)
	}
	return m
}

func assertKeys(t *testing.T, m map[string]any, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if _, ok := m[k]; !ok {
			t.Errorf("message %v missing field %q", m["type"], k)
		}
	}
}

func strField(t *testing.T, m map[string]any, key string) string {
	t.Helper()
	v, ok := m[key].(string)
	if !ok {
		t.Fatalf("field %q: want string, got %#v", key, m[key])
	}
	return v
}

func pairDevice(t *testing.T, c *websocket.Conn, code, name string) (token, deviceID, role string) {
	t.Helper()
	sendMsg(t, c, map[string]any{"type": "pair", "code": code, "device_name": name})
	m := readMsg(t, c)
	if m["type"] != "pair.ok" {
		t.Fatalf("want pair.ok, got %v", m)
	}
	assertKeys(t, m, "type", "device_id", "token", "role")
	return strField(t, m, "token"), strField(t, m, "device_id"), strField(t, m, "role")
}

func authDevice(t *testing.T, c *websocket.Conn, token string) (deviceID, role string) {
	t.Helper()
	sendMsg(t, c, map[string]any{"type": "auth", "token": token})
	m := readMsg(t, c)
	if m["type"] != "auth.ok" {
		t.Fatalf("want auth.ok, got %v", m)
	}
	assertKeys(t, m, "type", "device_id", "role")
	return strField(t, m, "device_id"), strField(t, m, "role")
}

// runChat collects chat.delta messages until chat.done for the given
// req_id and returns the session id and delta texts in order.
func runChat(t *testing.T, c *websocket.Conn, reqID string) (sessionID string, deltas []string) {
	t.Helper()
	for {
		m := readMsg(t, c)
		switch m["type"] {
		case "chat.delta":
			assertKeys(t, m, "type", "req_id", "session_id", "text")
			if strField(t, m, "req_id") != reqID {
				t.Fatalf("chat.delta req_id mismatch: %v", m)
			}
			deltas = append(deltas, strField(t, m, "text"))
		case "chat.done":
			assertKeys(t, m, "type", "req_id", "session_id")
			if strField(t, m, "req_id") != reqID {
				t.Fatalf("chat.done req_id mismatch: %v", m)
			}
			return strField(t, m, "session_id"), deltas
		case "chat.err":
			t.Fatalf("chat.err: %v", m["error"])
		default:
			t.Fatalf("unexpected message while streaming: %v", m)
		}
	}
}

func waitFor(t *testing.T, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestPairThenChat(t *testing.T) {
	env := newTestEnv(t)
	code, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, env)

	token, deviceID, role := pairDevice(t, c, code, "laptop")
	if role != store.RoleOwner {
		t.Fatalf("role = %q, want owner", role)
	}
	if token == "" || deviceID == "" {
		t.Fatal("empty token or device_id")
	}

	// Reused code -> pair.err with a clear text.
	sendMsg(t, c, map[string]any{"type": "pair", "code": code})
	m := readMsg(t, c)
	if m["type"] != "pair.err" {
		t.Fatalf("want pair.err for reused code, got %v", m)
	}
	assertKeys(t, m, "type", "error")
	if strField(t, m, "error") == "" {
		t.Error("empty pair.err text")
	}

	// Expired code -> pair.err.
	sum := sha256.Sum256([]byte("EXPIRED-CODE"))
	if err := env.store.CreatePairCode(hex.EncodeToString(sum[:]), store.RoleDevice, "old", -time.Minute); err != nil {
		t.Fatal(err)
	}
	sendMsg(t, c, map[string]any{"type": "pair", "code": "EXPIRED-CODE"})
	m = readMsg(t, c)
	if m["type"] != "pair.err" {
		t.Fatalf("want pair.err for expired code, got %v", m)
	}

	// Auth with the issued token.
	devID2, role2 := authDevice(t, c, token)
	if devID2 != deviceID || role2 != store.RoleOwner {
		t.Fatalf("auth.ok mismatch: device_id=%q role=%q", devID2, role2)
	}

	// agents.list
	sendMsg(t, c, map[string]any{"type": "agents.list", "req_id": "a1"})
	m = readMsg(t, c)
	if m["type"] != "agents.list" {
		t.Fatalf("want agents.list, got %v", m)
	}
	assertKeys(t, m, "type", "req_id", "agents")
	if strField(t, m, "req_id") != "a1" {
		t.Fatal("req_id mismatch")
	}
	agents, ok := m["agents"].([]any)
	if !ok || len(agents) != 1 {
		t.Fatalf("agents = %v", m["agents"])
	}
	a0, _ := agents[0].(map[string]any)
	assertKeys(t, a0, "id", "name", "status")
	if strField(t, a0, "id") != "mock" || strField(t, a0, "status") != "online" {
		t.Fatalf("agent = %v", a0)
	}

	// chat.send -> ordered deltas -> chat.done
	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "c1", "agent": "mock", "text": "привет"})
	sid, deltas := runChat(t, c, "c1")
	if got := strings.Join(deltas, ""); got != "Вы сказали: привет" {
		t.Fatalf("deltas joined = %q", got)
	}
	if len(deltas) < 2 {
		t.Errorf("expected multiple deltas, got %d", len(deltas))
	}

	// History: user message + assistant reply, no duplicates.
	msgs, err := env.store.ListMessages(sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 {
		t.Fatalf("messages = %d, want 2", len(msgs))
	}
	if msgs[0].Role != "user" || msgs[0].Text != "привет" {
		t.Fatalf("msgs[0] = %+v", msgs[0])
	}
	if msgs[1].Role != "assistant" || msgs[1].Text != "Вы сказали: привет" {
		t.Fatalf("msgs[1] = %+v", msgs[1])
	}
}

func TestAuth_Rejected(t *testing.T) {
	env := newTestEnv(t)
	ocode, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, env)
	ownerToken, _, _ := pairDevice(t, c, ocode, "laptop")

	// Unknown token -> auth.err.
	sendMsg(t, c, map[string]any{"type": "auth", "token": "bogus"})
	m := readMsg(t, c)
	if m["type"] != "auth.err" {
		t.Fatalf("want auth.err, got %v", m)
	}
	assertKeys(t, m, "type", "error")
	if strField(t, m, "error") == "" {
		t.Error("empty auth.err text")
	}

	// Paired then revoked device -> auth.err.
	dcode, _, err := env.pair.NewCode(store.RoleDevice, "phone")
	if err != nil {
		t.Fatal(err)
	}
	c2 := dial(t, env)
	dToken, dID, dRole := pairDevice(t, c2, dcode, "phone")
	if dRole != store.RoleDevice {
		t.Fatalf("role = %q, want device", dRole)
	}
	if err := env.store.RevokeDevice(dID); err != nil {
		t.Fatal(err)
	}
	c3 := dial(t, env)
	sendMsg(t, c3, map[string]any{"type": "auth", "token": dToken})
	m = readMsg(t, c3)
	if m["type"] != "auth.err" {
		t.Fatalf("want auth.err for revoked token, got %v", m)
	}

	// Daemon is alive: a fresh connection with a valid token works.
	c4 := dial(t, env)
	if _, role := authDevice(t, c4, ownerToken); role != store.RoleOwner {
		t.Fatalf("role = %q, want owner", role)
	}
}

func TestUnauthorizedMessage(t *testing.T) {
	env := newTestEnv(t)
	c := dial(t, env)
	for _, msg := range []map[string]any{
		{"type": "agents.list", "req_id": "u1"},
		{"type": "chat.send", "req_id": "u2", "agent": "mock", "text": "hi"},
		{"type": "devices.list", "req_id": "u3"},
	} {
		sendMsg(t, c, msg)
		m := readMsg(t, c)
		if m["type"] != "auth.err" || strField(t, m, "error") != "unauthorized" {
			t.Fatalf("want auth.err{unauthorized} for %v, got %v", msg["type"], m)
		}
	}

	// After auth the same connection works.
	code, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	token, _, _ := pairDevice(t, c, code, "laptop")
	authDevice(t, c, token)
	sendMsg(t, c, map[string]any{"type": "agents.list", "req_id": "u4"})
	m := readMsg(t, c)
	if m["type"] != "agents.list" {
		t.Fatalf("want agents.list after auth, got %v", m)
	}
}

func TestChat_UnknownAgent(t *testing.T) {
	env := newTestEnv(t)
	code, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, env)
	token, _, _ := pairDevice(t, c, code, "laptop")
	authDevice(t, c, token)

	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "x1", "agent": "nope", "text": "hi"})
	m := readMsg(t, c)
	if m["type"] != "chat.err" {
		t.Fatalf("want chat.err, got %v", m)
	}
	assertKeys(t, m, "type", "req_id", "error")
	if strField(t, m, "req_id") != "x1" {
		t.Fatalf("req_id = %q", strField(t, m, "req_id"))
	}
	if got := strField(t, m, "error"); got != "агент не найден" {
		t.Fatalf("error = %q, want %q", got, "агент не найден")
	}

	// The daemon answers the next request.
	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "x2", "agent": "mock", "text": "здравствуй"})
	sid, deltas := runChat(t, c, "x2")
	if got := strings.Join(deltas, ""); got != "Вы сказали: здравствуй" {
		t.Fatalf("deltas joined = %q", got)
	}
	msgs, err := env.store.ListMessages(sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 || msgs[0].Role != "user" || msgs[1].Role != "assistant" {
		t.Fatalf("messages = %+v", msgs)
	}
}

func TestStreamInterrupted(t *testing.T) {
	env := newTestEnv(t)
	code, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, env)
	token, _, _ := pairDevice(t, c, code, "laptop")
	authDevice(t, c, token)

	long := strings.Repeat("абвгдежзиклмнопрстуфхцчшщ", 4) // 88 runes -> ~20 chunks
	full := "Вы сказали: " + long
	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "s1", "agent": "mock", "text": long})

	// Wait for the first delta, then disconnect.
	var sid string
	for {
		m := readMsg(t, c)
		if m["type"] != "chat.delta" {
			t.Fatalf("want chat.delta, got %v", m)
		}
		sid = strField(t, m, "session_id")
		break
	}
	c.Close()

	// Store ends up with exactly the user message + a partial assistant
	// reply, written once, without duplicates.
	waitFor(t, "partial assistant message", func() bool {
		msgs, err := env.store.ListMessages(sid, 0)
		if err != nil {
			return false
		}
		if len(msgs) != 2 {
			return false
		}
		if msgs[0].Role != "user" || msgs[0].Text != long {
			return false
		}
		if msgs[1].Role != "assistant" {
			return false
		}
		partial := msgs[1].Text
		return partial != "" && len(partial) < len(full) && strings.HasPrefix(full, partial)
	})

	// No duplicates after the next connection.
	c2 := dial(t, env)
	authDevice(t, c2, token)
	time.Sleep(300 * time.Millisecond)
	msgs, err := env.store.ListMessages(sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 {
		t.Fatalf("messages after reconnect = %d, want 2", len(msgs))
	}
}

func TestDeviceRevoke_Roles(t *testing.T) {
	env := newTestEnv(t)
	ocode, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	dcode, _, err := env.pair.NewCode(store.RoleDevice, "phone")
	if err != nil {
		t.Fatal(err)
	}

	cO := dial(t, env)
	oToken, oID, oRole := pairDevice(t, cO, ocode, "laptop")
	if oRole != store.RoleOwner {
		t.Fatalf("owner role = %q", oRole)
	}
	authDevice(t, cO, oToken)

	cD := dial(t, env)
	dToken, dID, dRole := pairDevice(t, cD, dcode, "phone")
	if dRole != store.RoleDevice {
		t.Fatalf("device role = %q", dRole)
	}
	authDevice(t, cD, dToken)

	// devices.list (owner) with frozen field names.
	sendMsg(t, cO, map[string]any{"type": "devices.list", "req_id": "dl1"})
	m := readMsg(t, cO)
	if m["type"] != "devices.list" {
		t.Fatalf("want devices.list, got %v", m)
	}
	assertKeys(t, m, "type", "req_id", "devices")
	devs, _ := m["devices"].([]any)
	if len(devs) != 2 {
		t.Fatalf("devices = %v", m["devices"])
	}
	d0, _ := devs[0].(map[string]any)
	assertKeys(t, d0, "id", "name", "role", "created_at", "revoked")

	// A device trying to revoke -> device.revoke.err.
	sendMsg(t, cD, map[string]any{"type": "device.revoke", "req_id": "r1", "device_id": oID})
	m = readMsg(t, cD)
	if m["type"] != "device.revoke.err" {
		t.Fatalf("want device.revoke.err, got %v", m)
	}
	if strField(t, m, "error") == "" {
		t.Error("empty device.revoke.err text")
	}

	// Owner revokes the device -> device.revoke.ok.
	sendMsg(t, cO, map[string]any{"type": "device.revoke", "req_id": "r2", "device_id": dID})
	m = readMsg(t, cO)
	if m["type"] != "device.revoke.ok" {
		t.Fatalf("want device.revoke.ok, got %v", m)
	}
	assertKeys(t, m, "type", "req_id")
	if strField(t, m, "req_id") != "r2" {
		t.Fatalf("req_id = %q", strField(t, m, "req_id"))
	}

	// The revoked device can no longer authenticate.
	c2 := dial(t, env)
	sendMsg(t, c2, map[string]any{"type": "auth", "token": dToken})
	m = readMsg(t, c2)
	if m["type"] != "auth.err" {
		t.Fatalf("want auth.err after revoke, got %v", m)
	}

	// The owner cannot be revoked.
	sendMsg(t, cO, map[string]any{"type": "device.revoke", "req_id": "r3", "device_id": oID})
	m = readMsg(t, cO)
	if m["type"] != "device.revoke.err" {
		t.Fatalf("want device.revoke.err for owner target, got %v", m)
	}
}

func TestSessionsList(t *testing.T) {
	env := newTestEnv(t)
	code, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, env)
	token, _, _ := pairDevice(t, c, code, "laptop")
	authDevice(t, c, token)

	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "sl0", "agent": "mock", "text": "первый вопрос"})
	runChat(t, c, "sl0")

	sendMsg(t, c, map[string]any{"type": "sessions.list", "req_id": "sl1", "agent": "mock"})
	m := readMsg(t, c)
	if m["type"] != "sessions.list" {
		t.Fatalf("want sessions.list, got %v", m)
	}
	assertKeys(t, m, "type", "req_id", "sessions")
	sessions, _ := m["sessions"].([]any)
	if len(sessions) != 1 {
		t.Fatalf("sessions = %v", m["sessions"])
	}
	s0, _ := sessions[0].(map[string]any)
	assertKeys(t, s0, "id", "title", "updated_at")
	if strField(t, s0, "id") != "sess-1" {
		t.Fatalf("session id = %v", s0["id"])
	}
	if strField(t, s0, "title") != "первый вопрос" {
		t.Fatalf("title = %v", s0["title"])
	}

	// Unknown agent -> chat.err.
	sendMsg(t, c, map[string]any{"type": "sessions.list", "req_id": "sl2", "agent": "nope"})
	m = readMsg(t, c)
	if m["type"] != "chat.err" {
		t.Fatalf("want chat.err for unknown agent, got %v", m)
	}
}

func TestBroadcastURL(t *testing.T) {
	env := newTestEnv(t)
	ocode, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	dcode, _, err := env.pair.NewCode(store.RoleDevice, "phone")
	if err != nil {
		t.Fatal(err)
	}
	cO := dial(t, env)
	oToken, _, _ := pairDevice(t, cO, ocode, "laptop")
	authDevice(t, cO, oToken)
	cD := dial(t, env)
	dToken, _, _ := pairDevice(t, cD, dcode, "phone")
	authDevice(t, cD, dToken)

	env.hub.BroadcastURL("wss://hearth.local/ws")

	for i, c := range []*websocket.Conn{cO, cD} {
		m := readMsg(t, c)
		if m["type"] != "server.url" {
			t.Fatalf("conn %d: want server.url, got %v", i, m)
		}
		assertKeys(t, m, "type", "url")
		if strField(t, m, "url") != "wss://hearth.local/ws" {
			t.Fatalf("conn %d: url = %v", i, m["url"])
		}
	}
}

// TestBroadcastTunnelURL: BroadcastTunnelURL доставляет сообщение
// tunnel.url с публичным URL туннеля всем аутентифицированным
// подключениям (фаза 3, задача 4).
func TestBroadcastTunnelURL(t *testing.T) {
	env := newTestEnv(t)
	ocode, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	dcode, _, err := env.pair.NewCode(store.RoleDevice, "phone")
	if err != nil {
		t.Fatal(err)
	}
	cO := dial(t, env)
	oToken, _, _ := pairDevice(t, cO, ocode, "laptop")
	authDevice(t, cO, oToken)
	cD := dial(t, env)
	dToken, _, _ := pairDevice(t, cD, dcode, "phone")
	authDevice(t, cD, dToken)

	env.hub.BroadcastTunnelURL("https://abc-xyz.trycloudflare.com")

	for i, c := range []*websocket.Conn{cO, cD} {
		m := readMsg(t, c)
		if m["type"] != "tunnel.url" {
			t.Fatalf("conn %d: want tunnel.url, got %v", i, m)
		}
		assertKeys(t, m, "type", "url")
		if strField(t, m, "url") != "https://abc-xyz.trycloudflare.com" {
			t.Fatalf("conn %d: url = %v", i, m["url"])
		}
	}
}

// TestAuth_ReceivesCurrentTunnelURL: клиент, аутентифицировавшийся ПОСЛЕ
// рассылки tunnel.url, получает текущий адрес сразу после auth.ok
// (фаза 3, задача 5) — иначе поздно подключившийся телефон никогда не
// узнал бы актуальный URL туннеля.
func TestAuth_ReceivesCurrentTunnelURL(t *testing.T) {
	env := newTestEnv(t)
	env.hub.BroadcastTunnelURL("https://early-xyz.trycloudflare.com")

	code, _, err := env.pair.NewCode(store.RoleDevice, "late-phone")
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, env)
	token, _, _ := pairDevice(t, c, code, "late-phone")
	authDevice(t, c, token)

	m := readMsg(t, c)
	if m["type"] != "tunnel.url" {
		t.Fatalf("want tunnel.url after auth.ok, got %v", m)
	}
	assertKeys(t, m, "type", "url")
	if strField(t, m, "url") != "https://early-xyz.trycloudflare.com" {
		t.Fatalf("url = %v", m["url"])
	}
}

func TestHistory_SessionsAndMessages(t *testing.T) {
	env := newTestEnv(t)
	code, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, env)
	token, _, _ := pairDevice(t, c, code, "laptop")
	authDevice(t, c, token)

	// Первый чат: хаб создаёт store-сессию.
	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "h0", "agent": "mock", "text": "первый вопрос"})
	sid0, _ := runChat(t, c, "h0")

	// Продолжение той же сессии.
	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "h1", "agent": "mock", "session_id": sid0, "text": "второй вопрос"})
	runChat(t, c, "h1")

	// history.sessions — список store-сессий агента.
	sendMsg(t, c, map[string]any{"type": "history.sessions", "req_id": "h2", "agent": "mock"})
	m := readMsg(t, c)
	if m["type"] != "history.sessions" {
		t.Fatalf("want history.sessions, got %v", m)
	}
	assertKeys(t, m, "type", "req_id", "agent", "sessions")
	sessions, _ := m["sessions"].([]any)
	if len(sessions) != 1 {
		t.Fatalf("sessions = %v", m["sessions"])
	}
	s0, _ := sessions[0].(map[string]any)
	assertKeys(t, s0, "id", "title", "created_at")
	if strField(t, s0, "id") != sid0 {
		t.Fatalf("session id = %v, want %v", s0["id"], sid0)
	}
	if strField(t, s0, "title") != "первый вопрос" {
		t.Fatalf("title = %v", s0["title"])
	}

	// history.messages с limit: самое последнее сообщение.
	sendMsg(t, c, map[string]any{"type": "history.messages", "req_id": "h3", "session_id": sid0, "limit": 1})
	m = readMsg(t, c)
	if m["type"] != "history.messages" {
		t.Fatalf("want history.messages, got %v", m)
	}
	assertKeys(t, m, "type", "req_id", "session_id", "messages")
	msgs, _ := m["messages"].([]any)
	if len(msgs) != 1 {
		t.Fatalf("messages = %v", m["messages"])
	}
	m0, _ := msgs[0].(map[string]any)
	assertKeys(t, m0, "role", "text", "created_at")
	if strField(t, m0, "role") != "assistant" {
		t.Fatalf("role = %v", m0["role"])
	}

	// Полный транскрипт: 4 сообщения, роли чередуются.
	sendMsg(t, c, map[string]any{"type": "history.messages", "req_id": "h4", "session_id": sid0})
	m = readMsg(t, c)
	if m["type"] != "history.messages" {
		t.Fatalf("want history.messages, got %v", m)
	}
	msgs, _ = m["messages"].([]any)
	if len(msgs) != 4 {
		t.Fatalf("messages = %v", m["messages"])
	}
	wantRoles := []string{"user", "assistant", "user", "assistant"}
	for i, want := range wantRoles {
		mi, _ := msgs[i].(map[string]any)
		if strField(t, mi, "role") != want {
			t.Fatalf("role[%d] = %v, want %v", i, mi["role"], want)
		}
	}

	// Неизвестная сессия — пустой массив, не ошибка.
	sendMsg(t, c, map[string]any{"type": "history.messages", "req_id": "h5", "session_id": "nope"})
	m = readMsg(t, c)
	if m["type"] != "history.messages" {
		t.Fatalf("want history.messages for unknown session, got %v", m)
	}
	msgs, _ = m["messages"].([]any)
	if len(msgs) != 0 {
		t.Fatalf("messages for unknown session = %v", m["messages"])
	}

	// Неизвестный агент — пустой список сессий.
	sendMsg(t, c, map[string]any{"type": "history.sessions", "req_id": "h6", "agent": "nope"})
	m = readMsg(t, c)
	if m["type"] != "history.sessions" {
		t.Fatalf("want history.sessions, got %v", m)
	}
	sessions, _ = m["sessions"].([]any)
	if len(sessions) != 0 {
		t.Fatalf("sessions for unknown agent = %v", m["sessions"])
	}
}

func TestHistory_Unauthorized(t *testing.T) {
	env := newTestEnv(t)
	c := dial(t, env)

	sendMsg(t, c, map[string]any{"type": "history.sessions", "req_id": "u0", "agent": "mock"})
	m := readMsg(t, c)
	if m["type"] != "auth.err" {
		t.Fatalf("want auth.err, got %v", m)
	}

	sendMsg(t, c, map[string]any{"type": "history.messages", "req_id": "u1", "session_id": "x"})
	m = readMsg(t, c)
	if m["type"] != "auth.err" {
		t.Fatalf("want auth.err, got %v", m)
	}
}

// --- Hearth v1, этап 3: агент, создающий сессии сам (путь SessionCreator) ---

// creatorAgent имитирует hermesgw: сессии создаются на стороне агента
// (агентские идентификаторы), транскрипт живёт у агента. Реализует
// adapter.SessionCreator и adapter.HistoryAgent.
type creatorAgent struct {
	mu         sync.Mutex
	nextID     int
	transcript map[string][]adapter.Message
}

func newCreatorAgent() *creatorAgent {
	return &creatorAgent{transcript: make(map[string][]adapter.Message)}
}

func (a *creatorAgent) ID() string   { return "creator" }
func (a *creatorAgent) Name() string { return "Creator Agent" }

func (a *creatorAgent) Status(context.Context) (string, error) { return "online", nil }

// Sessions отдаёт список сессий, созданных на стороне агента.
func (a *creatorAgent) Sessions(_ context.Context) ([]adapter.SessionInfo, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]adapter.SessionInfo, 0, a.nextID)
	for i := 1; i <= a.nextID; i++ {
		out = append(out, adapter.SessionInfo{ID: fmt.Sprintf("creator-sess-%d", i), Title: "создана агентом"})
	}
	return out, nil
}

func (a *creatorAgent) CreateSession(_ context.Context, _ string) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.nextID++
	sid := fmt.Sprintf("creator-sess-%d", a.nextID)
	a.transcript[sid] = []adapter.Message{}
	return sid, nil
}

func (a *creatorAgent) Chat(_ context.Context, req adapter.ChatRequest) (adapter.Stream, error) {
	now := time.Now()
	a.mu.Lock()
	a.transcript[req.SessionID] = append(a.transcript[req.SessionID],
		adapter.Message{Role: "user", Text: req.Text, CreatedAt: now},
		adapter.Message{Role: "assistant", Text: "agent-echo: " + req.Text, CreatedAt: now},
	)
	a.mu.Unlock()
	return &onceStream{chunk: adapter.Chunk{Text: "stream-echo: " + req.Text, Done: true}}, nil
}

func (a *creatorAgent) History(_ context.Context, sessionID string, _ int) ([]adapter.Message, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	msgs := a.transcript[sessionID]
	out := make([]adapter.Message, len(msgs))
	copy(out, msgs)
	return out, nil
}

// onceStream отдаёт один чанк, затем io.EOF.
type onceStream struct {
	chunk adapter.Chunk
	sent  bool
}

func (s *onceStream) Recv() (adapter.Chunk, error) {
	if s.sent {
		return adapter.Chunk{}, io.EOF
	}
	s.sent = true
	return s.chunk, nil
}

func (s *onceStream) Close() error { return nil }

// TestChatSend_AgentCreatesSession проверяет путь SessionCreator: новая
// сессия создаётся агентом, хаба до неё нет, но стор обязан получить
// зеркало сессии, иначе AddMessage вернёт ErrNotFound и chat.send упадёт.
func TestChatSend_AgentCreatesSession(t *testing.T) {
	env := newTestEnv(t)
	env.hub.cfg.Registry.Register(newCreatorAgent())

	code, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, env)
	token, _, _ := pairDevice(t, c, code, "laptop")
	authDevice(t, c, token)

	// Новый чат: сессию создаёт агент.
	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "k0", "agent": "creator", "text": "первое"})
	sid, deltas := runChat(t, c, "k0")
	if sid != "creator-sess-1" {
		t.Fatalf("session id = %v, want creator-sess-1", sid)
	}
	if got := strings.Join(deltas, ""); got != "stream-echo: первое" {
		t.Fatalf("deltas = %q", got)
	}

	// Сессия и сообщения должны быть в сторе.
	sessions, err := env.store.ListSessions("creator")
	if err != nil {
		t.Fatal(err)
	}
	if len(sessions) != 1 || sessions[0].ID != sid {
		t.Fatalf("store sessions = %v, want [creator-sess-1]", sessions)
	}
	storeMsgs, err := env.store.ListMessages(sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(storeMsgs) != 2 || storeMsgs[0].Role != "user" || storeMsgs[1].Role != "assistant" {
		t.Fatalf("store messages = %v", storeMsgs)
	}

	// history.messages с агентом → транскрипт агента, не стора.
	sendMsg(t, c, map[string]any{"type": "history.messages", "req_id": "k1", "agent": "creator", "session_id": sid})
	m := readMsg(t, c)
	if m["type"] != "history.messages" {
		t.Fatalf("want history.messages, got %v", m)
	}
	msgs, _ := m["messages"].([]any)
	if len(msgs) != 2 {
		t.Fatalf("agent transcript = %v", m["messages"])
	}
	m1, _ := msgs[1].(map[string]any)
	if strField(t, m1, "text") != "agent-echo: первое" {
		t.Fatalf("history.messages routed to store, not agent: %v", m["messages"])
	}

	// Продолжение той же сессии.
	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "k2", "agent": "creator", "session_id": sid, "text": "второе"})
	sid2, _ := runChat(t, c, "k2")
	if sid2 != sid {
		t.Fatalf("continuation session id = %v, want %v", sid2, sid)
	}
}

// repeatCreatorAgent всегда возвращает один и тот же идентификатор сессии —
// имитация гейтвея, вернувшего уже известную сессию (title-as-identity
// resolve, повтор после потерянного ответа).
type repeatCreatorAgent struct{ *creatorAgent }

func (a *repeatCreatorAgent) CreateSession(_ context.Context, _ string) (string, error) {
	return "creator-sess-fixed", nil
}

// TestChatSend_AgentReturnsExistingSessionTolerated: если агент вернул sid,
// который стор уже знает, chat.send не имеет права падать в chat.err —
// сессия уже зеркальнута, продолжение идёт по ней (иначе UNIQUE constraint
// на sessions.id роняет каждый второй чат, как в приёмке probe5 тест B).
func TestChatSend_AgentReturnsExistingSessionTolerated(t *testing.T) {
	env := newTestEnv(t)
	env.hub.cfg.Registry.Register(&repeatCreatorAgent{newCreatorAgent()})

	code, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, env)
	token, _, _ := pairDevice(t, c, code, "laptop")
	authDevice(t, c, token)

	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "k0", "agent": "creator", "text": "первое"})
	sid, _ := runChat(t, c, "k0")

	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "k1", "agent": "creator", "text": "второе"})
	sid2, deltas := runChat(t, c, "k1")
	if sid2 != sid {
		t.Fatalf("second chat sid = %v, want %v", sid2, sid)
	}
	if got := strings.Join(deltas, ""); got != "stream-echo: второе" {
		t.Fatalf("deltas = %q", got)
	}

	sessions, err := env.store.ListSessions("creator")
	if err != nil {
		t.Fatal(err)
	}
	if len(sessions) != 1 {
		t.Fatalf("store sessions = %v, want exactly one mirror", sessions)
	}
}
