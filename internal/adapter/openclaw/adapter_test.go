package openclaw

// Тесты адаптера (Task 4). Фейковый WS-gateway: challenge → connect
// (проверка ed25519-подписи v3) → hello-ok → RPC chat.send / sessions.list.
// Живые сервисы не дёргаются — только httptest.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/NordSteph/hearth/internal/adapter"
)

// chatGateway — фейковый gateway с поддержкой chat.send и sessions.list.
// mode определяет поведение после hello-ok:
//
//	"chat"     — ack + 3 дельты ("Привет", ",", "мир") + чужой runId + lifecycle completed
//	"chatErr"  — ack ok:false code=TEST_ERR
//	"seq"      — дельты с seq 5,3,7 + completed (приняты только 5 и 7)
//	"drop"     — первое соединение: ack + одна дельта "ЧАСТЬ" и обрыв; далее норм
//	"sessions" — sessions.list с двумя сессиями
//	"pairing"  — connect отвечает PAIRING_REQUIRED
type chatGateway struct {
	srv   *httptest.Server
	mu    sync.Mutex
	mode  string
	conns int
	chats []map[string]any
}

func (cg *chatGateway) connectionCount() int {
	cg.mu.Lock()
	defer cg.mu.Unlock()
	return cg.conns
}

func (cg *chatGateway) chatRequests() []map[string]any {
	cg.mu.Lock()
	defer cg.mu.Unlock()
	out := make([]map[string]any, len(cg.chats))
	copy(out, cg.chats)
	return out
}

func newChatGateway(t *testing.T, mode string) *chatGateway {
	t.Helper()
	cg := &chatGateway{mode: mode}
	cg.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		cg.mu.Lock()
		cg.conns++
		first := cg.conns == 1
		cg.mu.Unlock()
		defer conn.Close()
		conn.SetReadLimit(64 << 10)

		// 1. challenge
		nonce := "test-nonce-chat-gw"
		if err := conn.WriteJSON(map[string]any{
			"type":    "event",
			"event":   "connect.challenge",
			"payload": map[string]any{"nonce": nonce, "ts": time.Now().UnixMilli()},
		}); err != nil {
			return
		}

		// 2. connect (сервер проверяет ed25519-подпись по device-блоку)
		var frame struct {
			Type   string          `json:"type"`
			ID     string          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := conn.ReadJSON(&frame); err != nil || frame.Method != "connect" {
			return
		}
		var cp connectParams
		if err := json.Unmarshal(frame.Params, &cp); err != nil {
			return
		}
		if !verifyConnectSig(&cp, nonce) {
			conn.WriteJSON(map[string]any{
				"type": "res", "id": frame.ID, "ok": false,
				"error": map[string]any{"code": "4001", "message": "invalid signature"},
			})
			return
		}
		if cg.mode == "pairing" {
			conn.WriteJSON(map[string]any{
				"type": "res", "id": frame.ID, "ok": false,
				"error": map[string]any{"code": "PAIRING_REQUIRED", "message": "device not approved"},
			})
			// Соединение остаётся открытым до закрытия клиентом.
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
		if err := conn.WriteJSON(map[string]any{
			"type": "res", "id": frame.ID, "ok": true,
			"payload": map[string]any{"type": "hello-ok", "protocol": 3},
		}); err != nil {
			return
		}

		// 3. RPC-цикл
		for {
			var req struct {
				Type   string         `json:"type"`
				ID     string         `json:"id"`
				Method string         `json:"method"`
				Params map[string]any `json:"params"`
			}
			if err := conn.ReadJSON(&req); err != nil {
				return
			}
			if req.Type != "req" {
				continue
			}
			switch req.Method {
			case "chat.send":
				if !handleChatSend(cg, conn, req.ID, req.Params, first) {
					return
				}
			case "sessions.list":
				conn.WriteJSON(map[string]any{
					"type": "res", "id": req.ID, "ok": true,
					"payload": sessionsPayload(),
				})
			default:
				conn.WriteJSON(map[string]any{
					"type": "res", "id": req.ID, "ok": true,
					"payload": map[string]any{},
				})
			}
		}
	}))
	t.Cleanup(func() { cg.srv.Close() })
	return cg
}

// handleChatSend обрабатывает chat.send; false — соединение нужно закрыть.
func handleChatSend(cg *chatGateway, conn *websocket.Conn, reqID string, params map[string]any, first bool) bool {
	cg.mu.Lock()
	cg.chats = append(cg.chats, params)
	mode := cg.mode
	cg.mu.Unlock()

	if mode == "chatErr" {
		conn.WriteJSON(map[string]any{
			"type": "res", "id": reqID, "ok": false,
			"error": map[string]any{"code": "TEST_ERR", "message": "boom"},
		})
		return true
	}

	// ack с runId
	if err := conn.WriteJSON(map[string]any{
		"type": "res", "id": reqID, "ok": true,
		"payload": map[string]any{"runId": "run-1", "status": "accepted"},
	}); err != nil {
		return false
	}

	switch {
	case mode == "drop" && first:
		// одна дельта и обрыв соединения посреди стрима
		sendAgentEvent(conn, 1, "run-1", "message", map[string]any{"text": "ЧАСТЬ"})
		return false
	case mode == "seq":
		sendAgentEvent(conn, 5, "run-1", "message", map[string]any{"text": "Пять"})
		sendAgentEvent(conn, 3, "run-1", "message", map[string]any{"text": "Три"})
		sendAgentEvent(conn, 7, "run-1", "message", map[string]any{"text": "Семь"})
		sendAgentEvent(conn, 9, "run-1", "lifecycle", map[string]any{"status": "completed"})
	default:
		sendAgentEvent(conn, 1, "run-1", "message", map[string]any{"text": "Привет"})
		// событие другого runId — должно быть отфильтровано
		sendAgentEvent(conn, 2, "run-OTHER", "message", map[string]any{"text": "ЧУЖОЙ"})
		sendAgentEvent(conn, 2, "run-1", "message", map[string]any{"delta": ","})
		sendAgentEvent(conn, 3, "run-1", "message", map[string]any{"content": "мир"})
		sendAgentEvent(conn, 4, "run-1", "lifecycle", map[string]any{"status": "completed"})
	}
	return true
}

func sendAgentEvent(conn *websocket.Conn, seq int, runID, stream string, data map[string]any) {
	conn.WriteJSON(map[string]any{
		"type":    "event",
		"event":   "agent",
		"payload": map[string]any{"runId": runID, "seq": seq, "stream": stream, "ts": time.Now().UnixMilli(), "data": data},
	})
}

func sessionsPayload() map[string]any {
	return map[string]any{"sessions": []any{
		map[string]any{"id": "sess-1", "title": "Первая сессия", "updatedAt": 1734172800000},
		map[string]any{"key": "sess-2", "label": "Вторая сессия", "updated_at": 1734176400000},
	}}
}

// mustNewAdapter создаёт адаптер с identity в temp-каталоге.
func mustNewAdapter(t *testing.T, cfg AdapterConfig) *Adapter {
	t.Helper()
	a, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

func testAdapterConfig(t *testing.T, srvURL string) AdapterConfig {
	return AdapterConfig{
		WSURL:        wsURL(srvURL),
		GatewayToken: "test-gateway-token",
		IdentityPath: filepath.Join(t.TempDir(), "openclaw-device.json"),
	}
}

// recvUntilEOF читает стрим до io.EOF, возвращает тексты чанков;
// любая другая ошибка — t.Fatalf.
func recvUntilEOF(t *testing.T, s adapter.Stream) []string {
	t.Helper()
	var out []string
	for {
		ch, err := s.Recv()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		out = append(out, ch.Text)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Сценарий 1: Adapter реализует adapter.Agent; значения по умолчанию;
// пустой WSURL — ошибка New.
func TestAdapterImplementsAgent(t *testing.T) {
	var agent adapter.Agent = mustNewAdapter(t, AdapterConfig{WSURL: "ws://127.0.0.1:1"})
	if agent.ID() != "openclaw" {
		t.Fatalf("ID = %q, want %q", agent.ID(), "openclaw")
	}
	if agent.Name() != "OpenClaw" {
		t.Fatalf("Name = %q, want %q", agent.Name(), "OpenClaw")
	}
	if _, err := New(AdapterConfig{}); err == nil {
		t.Fatal("New с пустым WSURL обязан вернуть ошибку")
	}
}

// Сценарий 2: Status до подключения — "offline" без dial;
// после успешного connect — "online".
func TestStatusLazyConnect(t *testing.T) {
	cg := newChatGateway(t, "chat")
	a := mustNewAdapter(t, testAdapterConfig(t, cg.srv.URL))
	defer a.Close()
	ctx := context.Background()

	st, err := a.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st != "offline" {
		t.Fatalf("Status до подключения = %q, want %q", st, "offline")
	}
	if cg.connectionCount() != 0 {
		t.Fatalf("Status не должен делать dial: connections = %d", cg.connectionCount())
	}

	stream, err := a.Chat(ctx, adapter.ChatRequest{SessionID: "s-lazy", Text: "привет"})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	recvUntilEOF(t, stream)

	st, err = a.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st != "online" {
		t.Fatalf("Status после connect = %q, want %q", st, "online")
	}
}

// Сценарий 3: Chat happy — 3 текстовых чанка, затем io.EOF;
// сервер получил chat.send с sessionKey/message/idempotencyKey (без опц. полей).
func TestChatHappyPath(t *testing.T) {
	cg := newChatGateway(t, "chat")
	a := mustNewAdapter(t, testAdapterConfig(t, cg.srv.URL))
	defer a.Close()

	stream, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "sess-42", Text: "привет"})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	got := recvUntilEOF(t, stream)
	want := []string{"Привет", ",", "мир"}
	if !equalStrings(got, want) {
		t.Fatalf("chunks = %v, want %v", got, want)
	}

	chats := cg.chatRequests()
	if len(chats) != 1 {
		t.Fatalf("chat.send count = %d, want 1", len(chats))
	}
	p := chats[0]
	if len(p) != 3 {
		t.Fatalf("chat.send params = %v, want ровно 3 поля (без опциональных)", p)
	}
	if p["sessionKey"] != "sess-42" {
		t.Fatalf("sessionKey = %v, want %q", p["sessionKey"], "sess-42")
	}
	if p["message"] != "привет" {
		t.Fatalf("message = %v, want %q", p["message"], "привет")
	}
	if idem, _ := p["idempotencyKey"].(string); idem == "" {
		t.Fatalf("idempotencyKey пустой: %v", p["idempotencyKey"])
	}
}

// Сценарий 4: пустой SessionID — генерируются непустые и разные sessionKey.
func TestChatGeneratesSessionKey(t *testing.T) {
	cg := newChatGateway(t, "chat")
	a := mustNewAdapter(t, testAdapterConfig(t, cg.srv.URL))
	defer a.Close()
	ctx := context.Background()

	s1, err := a.Chat(ctx, adapter.ChatRequest{Text: "раз"})
	if err != nil {
		t.Fatalf("Chat 1: %v", err)
	}
	recvUntilEOF(t, s1)
	s2, err := a.Chat(ctx, adapter.ChatRequest{Text: "два"})
	if err != nil {
		t.Fatalf("Chat 2: %v", err)
	}
	recvUntilEOF(t, s2)

	chats := cg.chatRequests()
	if len(chats) != 2 {
		t.Fatalf("chat.send count = %d, want 2", len(chats))
	}
	k1, _ := chats[0]["sessionKey"].(string)
	k2, _ := chats[1]["sessionKey"].(string)
	if k1 == "" || k2 == "" {
		t.Fatalf("sessionKey пустые: %q, %q", k1, k2)
	}
	if k1 == k2 {
		t.Fatalf("sessionKey должны отличаться: %q", k1)
	}
	i1, _ := chats[0]["idempotencyKey"].(string)
	i2, _ := chats[1]["idempotencyKey"].(string)
	if i1 == "" || i2 == "" || i1 == i2 {
		t.Fatalf("idempotencyKey должны быть непустыми и разными: %q, %q", i1, i2)
	}
}

// Сценарий 5: res ok:false на chat.send (code TEST_ERR) —
// Recv возвращает ошибку, стрим закрывается (далее io.EOF).
func TestChatSendRejected(t *testing.T) {
	cg := newChatGateway(t, "chatErr")
	a := mustNewAdapter(t, testAdapterConfig(t, cg.srv.URL))
	defer a.Close()

	stream, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "s-err", Text: "привет"})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	_, err = stream.Recv()
	if err == nil {
		t.Fatal("Recv обязан вернуть ошибку на res ok:false")
	}
	if !strings.Contains(err.Error(), "TEST_ERR") {
		t.Fatalf("ошибка должна содержать код TEST_ERR: %v", err)
	}
	if _, err2 := stream.Recv(); !errors.Is(err2, io.EOF) {
		t.Fatalf("второй Recv = %v, want io.EOF (стрим закрыт)", err2)
	}
}

// Сценарий 6: события с убывающим seq пропускаются (seq 5,3,7 → текст 5 и 7).
func TestChatSeqMonotonic(t *testing.T) {
	cg := newChatGateway(t, "seq")
	a := mustNewAdapter(t, testAdapterConfig(t, cg.srv.URL))
	defer a.Close()

	stream, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "s-seq", Text: "привет"})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	got := recvUntilEOF(t, stream)
	want := []string{"Пять", "Семь"}
	if !equalStrings(got, want) {
		t.Fatalf("chunks = %v, want %v (событие с seq=3 должно быть пропущено)", got, want)
	}
}

// Сценарий 7: разрыв соединения во время стрима — Recv возвращает
// ErrDisconnected; следующий Chat переподключается и работает.
func TestChatDisconnectReconnect(t *testing.T) {
	cg := newChatGateway(t, "drop")
	a := mustNewAdapter(t, testAdapterConfig(t, cg.srv.URL))
	defer a.Close()
	ctx := context.Background()

	s1, err := a.Chat(ctx, adapter.ChatRequest{SessionID: "s-drop", Text: "привет"})
	if err != nil {
		t.Fatalf("Chat 1: %v", err)
	}
	ch, err := s1.Recv()
	if err != nil {
		t.Fatalf("Recv 1: %v", err)
	}
	if ch.Text != "ЧАСТЬ" {
		t.Fatalf("chunk = %q, want %q", ch.Text, "ЧАСТЬ")
	}
	_, err = s1.Recv()
	if !errors.Is(err, ErrDisconnected) {
		t.Fatalf("Recv 2 = %v, want ErrDisconnected", err)
	}

	// Второй вызов — переподключение (новое соединение к тому же серверу).
	s2, err := a.Chat(ctx, adapter.ChatRequest{SessionID: "s-after", Text: "привет"})
	if err != nil {
		t.Fatalf("Chat 2 (после разрыва): %v", err)
	}
	got := recvUntilEOF(t, s2)
	want := []string{"Привет", ",", "мир"}
	if !equalStrings(got, want) {
		t.Fatalf("chunks после переподключения = %v, want %v", got, want)
	}
	if cg.connectionCount() != 2 {
		t.Fatalf("connections = %d, want 2", cg.connectionCount())
	}
}

// Сценарий 8: PAIRING_REQUIRED — Status "auth_error", Chat возвращает
// ErrPairingRequired (errors.Is); повторные вызовы не ретраят.
func TestChatPairingRequired(t *testing.T) {
	cg := newChatGateway(t, "pairing")
	a := mustNewAdapter(t, testAdapterConfig(t, cg.srv.URL))
	defer a.Close()
	ctx := context.Background()

	_, err := a.Chat(ctx, adapter.ChatRequest{SessionID: "s-pair", Text: "привет"})
	if !errors.Is(err, ErrPairingRequired) {
		t.Fatalf("Chat = %v, want ErrPairingRequired", err)
	}
	st, serr := a.Status(ctx)
	if serr != nil {
		t.Fatalf("Status: %v", serr)
	}
	if st != "auth_error" {
		t.Fatalf("Status = %q, want %q", st, "auth_error")
	}
	_, err2 := a.Chat(ctx, adapter.ChatRequest{SessionID: "s-pair2", Text: "ещё"})
	if !errors.Is(err2, ErrPairingRequired) {
		t.Fatalf("повторный Chat = %v, want ErrPairingRequired", err2)
	}
	if cg.connectionCount() != 1 {
		t.Fatalf("connections = %d, want 1 (без ретраев)", cg.connectionCount())
	}
}

// Сценарий 9: Sessions — толерантный маппинг 2 сессий
// (id/key, title/label, updatedAt/updated_at из мс).
func TestSessionsMapping(t *testing.T) {
	cg := newChatGateway(t, "sessions")
	a := mustNewAdapter(t, testAdapterConfig(t, cg.srv.URL))
	defer a.Close()

	sessions, err := a.Sessions(context.Background())
	if err != nil {
		t.Fatalf("Sessions: %v", err)
	}
	if len(sessions) != 2 {
		t.Fatalf("sessions count = %d, want 2", len(sessions))
	}
	if sessions[0].ID != "sess-1" || sessions[0].Title != "Первая сессия" {
		t.Fatalf("sessions[0] = %+v", sessions[0])
	}
	if want := time.UnixMilli(1734172800000); !sessions[0].UpdatedAt.Equal(want) {
		t.Fatalf("sessions[0].UpdatedAt = %v, want %v", sessions[0].UpdatedAt, want)
	}
	if sessions[1].ID != "sess-2" || sessions[1].Title != "Вторая сессия" {
		t.Fatalf("sessions[1] = %+v", sessions[1])
	}
	if want := time.UnixMilli(1734176400000); !sessions[1].UpdatedAt.Equal(want) {
		t.Fatalf("sessions[1].UpdatedAt = %v, want %v", sessions[1].UpdatedAt, want)
	}
}

// Сценарий 10: Close идемпотентен; горутины стрима завершаются.
func TestCloseIdempotentNoGoroutineLeak(t *testing.T) {
	cg := newChatGateway(t, "chat")
	a := mustNewAdapter(t, testAdapterConfig(t, cg.srv.URL))
	ctx := context.Background()

	baseline := runtime.NumGoroutine()

	stream, err := a.Chat(ctx, adapter.ChatRequest{SessionID: "s-leak", Text: "привет"})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	recvUntilEOF(t, stream)

	// Второй стрим закрываем явно, не вычитывая до конца.
	stream2, err := a.Chat(ctx, adapter.ChatRequest{SessionID: "s-leak2", Text: "ещё"})
	if err != nil {
		t.Fatalf("Chat 2: %v", err)
	}
	if err := stream2.Close(); err != nil {
		t.Fatalf("stream Close: %v", err)
	}
	if err := stream2.Close(); err != nil {
		t.Fatalf("повторный stream Close не идемпотентен: %v", err)
	}

	if err := a.Close(); err != nil {
		t.Fatalf("Adapter Close: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("Adapter Close не идемпотентен: %v", err)
	}

	time.Sleep(400 * time.Millisecond)
	if got := runtime.NumGoroutine(); got > baseline+2 {
		t.Fatalf("утечка горутин: baseline %d, после Close %d", baseline, got)
	}
}