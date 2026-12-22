//go:build e2e

package e2e

// T6 «E2E: два агента на фейковых серверах» (план фазы 2 «Adapters»).
//
// Сценарий (бриф task-6-brief.md): discovery находит оба фейковых сервиса,
// Registry отдаёт адаптеры, Status/Chat/Sessions работают у обоих; после
// остановки фейковых серверов — offline/ошибка, без паник.
//
// УПРОЩЕНИЕ v1.0 (бриф, п.5): проверка идёт напрямую через Registry, без
// прогона через WS-хаб — сквозной путь «клиент → hub → адаптер» уже покрыт
// TestE2E_PairChatRestart в этом же пакете.
//
// Только loopback/httptest: реальные Hermes/OpenClaw не поднимаются.
// Все токены ниже — фейковые тестовые заглушки, не секреты.

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/NordSteph/hearth/internal/adapter/hermes"
	"github.com/NordSteph/hearth/internal/adapter/openclaw"
	"github.com/NordSteph/hearth/internal/discovery"
)

const (
	e2eHermesKeyEnv = "HEARTH_E2E_HERMES_API_KEY"
	e2eHermesKey    = "e2e-fake-hermes-key"    // фейковый ключ, не секрет
	e2eGatewayToken = "e2e-fake-gateway-token" // фейковый токен gateway, не секрет
	e2eGatewayNonce = "e2e-nonce-0123456789abcdef"
	e2eGatewayTS    = int64(1765756800000) // фиксированный ts, детерминизм
)

// e2eFakeServer — httptest-сервер с идемпотентной остановкой.
type e2eFakeServer struct {
	*httptest.Server
	once sync.Once
	// closeConns, если задан, рвёт hijacked WS-соединения:
	// httptest.CloseClientConnections их не закрывает (обработчик остаётся
	// блокирован на ReadJSON, клиент FIN не получает), поэтому фейковый
	// gateway закрывает их сам — как настоящий сервис при остановке.
	closeConns func()
}

// shutdown имитирует остановку сервиса: сначала рвём hijacked WS-соединения,
// затем оставшиеся клиентские соединения, затем закрываем listener.
func (s *e2eFakeServer) shutdown() {
	s.once.Do(func() {
		if s.closeConns != nil {
			s.closeConns()
		}
		s.CloseClientConnections()
		s.Close()
	})
}

// e2eSSE форматирует одно SSE-событие (тот же формат, что в hermes-тестах).
func e2eSSE(event, data string) string {
	return "event: " + event + "\ndata: " + data + "\n\n"
}

// e2eWSURL конвертирует http(s)-URL в ws(s)-URL.
func e2eWSURL(httpURL string) string {
	return "ws" + strings.TrimPrefix(httpURL, "http")
}

// --- Фейковый Hermes Agent: /health, /api/sessions, /api/sessions/{id}/chat/stream ---

// newFakeHermesServer поднимает фейковый Hermes на loopback:
//   - GET /health => 200 (для Status и discovery-пробы);
//   - GET /api/sessions?limit=100&offset=0 => один сессией;
//   - POST /api/sessions/{id}/chat/stream => SSE: delta "H", delta "i",
//     run.completed (ключи не проверяются строго — «любой Bearer»).
func newFakeHermesServer(t *testing.T) *e2eFakeServer {
	t.Helper()
	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("health: method = %s, want GET", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	mux.HandleFunc("/api/sessions", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("sessions: method = %s, want GET", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if got := r.URL.Query().Get("limit"); got != "100" {
			t.Errorf("sessions: limit query = %q, want 100", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"sessions":[{"id":"sess-e2e-1","title":"E2E-сессия","updated_at":"2026-12-15T10:00:00Z"}]}`))
	})

	mux.HandleFunc("/api/sessions/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/chat/stream") {
			http.NotFound(w, r)
			return
		}
		var body struct {
			Input string `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Input == "" {
			t.Error("chat/stream: пустой input в теле запроса")
		}
		if auth := r.Header.Get("Authorization"); !strings.HasPrefix(auth, "Bearer ") {
			t.Errorf("chat/stream: Authorization = %q, want префикс Bearer", auth)
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		events := []string{
			e2eSSE("assistant.delta", `{"text":"H"}`),
			e2eSSE("assistant.delta", `{"text":"i"}`),
			e2eSSE("run.completed", `{"status":"completed"}`),
		}
		for _, ev := range events {
			if _, err := fmt.Fprint(w, ev); err != nil {
				return // клиент отключился
			}
			flusher.Flush()
		}
	})

	srv := &e2eFakeServer{Server: httptest.NewServer(mux)}
	t.Cleanup(srv.shutdown)
	return srv
}

// --- Фейковый OpenClaw gateway: WS challenge → connect (подпись) → hello-ok → RPC ---

// e2eConnectParams — форма params connect-кадра (wire-имена как у клиента).
type e2eConnectParams struct {
	MinProtocol int `json:"minProtocol"`
	MaxProtocol int `json:"maxProtocol"`
	Client      struct {
		ID       string `json:"id"`
		Version  string `json:"version"`
		Platform string `json:"platform"`
		Mode     string `json:"mode"`
	} `json:"client"`
	Role   string   `json:"role"`
	Scopes []string `json:"scopes"`
	Auth   struct {
		Token string `json:"token"`
	} `json:"auth"`
	Device struct {
		ID        string `json:"id"`
		PublicKey string `json:"publicKey"`
		Signature string `json:"signature"`
		SignedAt  int64  `json:"signedAt"`
		Nonce     string `json:"nonce"`
	} `json:"device"`
}

// e2eVerifyConnectSig пересчитывает подпись device-блока тем же алгоритмом,
// что и клиент (BuildAuthPayloadV3 + ed25519) — аналог verifyConnectSig из
// internal/adapter/openclaw/client_test.go.
func e2eVerifyConnectSig(p *e2eConnectParams, nonce string) bool {
	pubRaw, err := base64.RawURLEncoding.DecodeString(p.Device.PublicKey)
	if err != nil || len(pubRaw) != ed25519.PublicKeySize {
		return false
	}
	payload := openclaw.BuildAuthPayloadV3(openclaw.PayloadParams{
		DeviceID:     p.Device.ID,
		ClientID:     p.Client.ID,
		ClientMode:   p.Client.Mode,
		Role:         p.Role,
		Scopes:       p.Scopes,
		SignedAtMs:   p.Device.SignedAt,
		Token:        p.Auth.Token,
		Nonce:        nonce,
		Platform:     p.Client.Platform,
		DeviceFamily: p.Client.Platform,
	})
	sigRaw, err := base64.RawURLEncoding.DecodeString(p.Device.Signature)
	if err != nil {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(pubRaw), []byte(payload), sigRaw)
}

// e2eSendAgentEvent отправляет одно agent-событие (формат как у клиента).
func e2eSendAgentEvent(t *testing.T, conn *websocket.Conn, seq int, runID, stream string, data map[string]any) {
	t.Helper()
	msg := map[string]any{
		"type":  "event",
		"event": "agent",
		"payload": map[string]any{
			"runId":  runID,
			"seq":    seq,
			"stream": stream,
			"ts":     e2eGatewayTS,
			"data":   data,
		},
	}
	if err := conn.WriteJSON(msg); err != nil {
		t.Errorf("gateway: write agent event: %v", err)
	}
}

// newFakeOpenClawGateway поднимает фейковый OpenClaw gateway на loopback:
//   - challenge с фиксированным nonce;
//   - connect-кадр: подпись device-блока проверяется (ed25519), при провале
//     — ответ 4001;
//   - hello-ok {protocol:4};
//   - RPC: chat.send => ack {runId} + agent-события (delta "O", delta "K",
//     lifecycle completed); sessions.list => одна сессия.
//
// Те же handshake-кадры получает и discovery-проба (upgrade + challenge);
// проба закрывает соединение сразу — обработчик корректно завершается.
func newFakeOpenClawGateway(t *testing.T) *e2eFakeServer {
	t.Helper()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

	var mu sync.Mutex
	var conns []*websocket.Conn

	handler := func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		mu.Lock()
		conns = append(conns, conn)
		mu.Unlock()
		defer func() {
			mu.Lock()
			for i, c := range conns {
				if c == conn {
					conns = append(conns[:i], conns[i+1:]...)
					break
				}
			}
			mu.Unlock()
			conn.Close()
		}()
		conn.SetReadLimit(64 << 10)

		challenge := map[string]any{
			"type":    "event",
			"event":   "connect.challenge",
			"payload": map[string]any{"nonce": e2eGatewayNonce, "ts": e2eGatewayTS},
		}
		if err := conn.WriteJSON(challenge); err != nil {
			return // discovery-проба уже закрыла соединение
		}

		var frame struct {
			Type   string          `json:"type"`
			ID     string          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := conn.ReadJSON(&frame); err != nil {
			return // проба отключилась до connect-кадра
		}
		if frame.Method != "connect" {
			return
		}
		var p e2eConnectParams
		if err := json.Unmarshal(frame.Params, &p); err != nil {
			t.Errorf("gateway: connect params decode: %v", err)
			return
		}
		if !e2eVerifyConnectSig(&p, e2eGatewayNonce) {
			t.Error("gateway: подпись device-блока connect-кадра не верна")
			_ = conn.WriteJSON(map[string]any{
				"type": "res", "id": frame.ID, "ok": false,
				"error": map[string]any{"code": "4001", "message": "invalid device signature"},
			})
			return
		}

		hello := map[string]any{
			"type": "res", "id": frame.ID, "ok": true,
			"payload": map[string]any{
				"type":     "hello-ok",
				"protocol": 4,
				"server":   map[string]any{"version": "e2e-fake-gateway"},
			},
		}
		if err := conn.WriteJSON(hello); err != nil {
			return
		}

		for {
			var req struct {
				Type   string `json:"type"`
				ID     string `json:"id"`
				Method string `json:"method"`
			}
			if err := conn.ReadJSON(&req); err != nil {
				return // соединение закрыто (адаптер/сервер останавливаются)
			}
			if req.Type != "req" {
				continue
			}
			switch req.Method {
			case "chat.send":
				ack := map[string]any{
					"type": "res", "id": req.ID, "ok": true,
					"payload": map[string]any{"runId": "run-e2e-1", "status": "accepted"},
				}
				if err := conn.WriteJSON(ack); err != nil {
					return
				}
				e2eSendAgentEvent(t, conn, 1, "run-e2e-1", "message", map[string]any{"text": "O"})
				e2eSendAgentEvent(t, conn, 2, "run-e2e-1", "message", map[string]any{"text": "K"})
				e2eSendAgentEvent(t, conn, 3, "run-e2e-1", "lifecycle", map[string]any{"status": "completed"})
			case "sessions.list":
				res := map[string]any{
					"type": "res", "id": req.ID, "ok": true,
					"payload": map[string]any{"sessions": []any{
						map[string]any{"id": "sess-e2e-1", "title": "E2E-сессия", "updatedAt": e2eGatewayTS},
					}},
				}
				if err := conn.WriteJSON(res); err != nil {
					return
				}
			default:
				_ = conn.WriteJSON(map[string]any{
					"type": "res", "id": req.ID, "ok": true, "payload": map[string]any{},
				})
			}
		}
	}

	srv := &e2eFakeServer{Server: httptest.NewServer(http.HandlerFunc(handler))}
	srv.closeConns = func() {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			// Жёсткое закрытие без close-фрейма: как обрыв процесса настоящего
			// сервиса; graceful Close() gorilla ждала бы ответа пира.
			_ = c.UnderlyingConn().Close()
		}
	}
	t.Cleanup(srv.shutdown)
	return srv
}

// e2eCollectStream читает поток до io.EOF и склеивает тексты чанков.
func e2eCollectStream(t *testing.T, s adapter.Stream) string {
	t.Helper()
	defer s.Close()
	var sb strings.Builder
	for {
		ch, err := s.Recv()
		if err == io.EOF {
			return sb.String()
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		sb.WriteString(ch.Text)
	}
}

// TestE2E_TwoAgentsOnFakeServers — сквозной сценарий T6.
func TestE2E_TwoAgentsOnFakeServers(t *testing.T) {
	hermesSrv := newFakeHermesServer(t)
	gwSrv := newFakeOpenClawGateway(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Discovery находит обоих агентов (пробы идут параллельно).
	targets := []discovery.Target{
		{Type: "hermes", Name: "hermes-fake", BaseURL: hermesSrv.URL},
		{Type: "openclaw", Name: "openclaw-fake", BaseURL: e2eWSURL(gwSrv.URL)},
	}
	found := discovery.Discover(ctx, targets, 2*time.Second)
	if len(found) != 2 {
		t.Fatalf("Discover: найдено %d из 2: %+v", len(found), found)
	}
	byType := map[string]discovery.DiscoveredAgent{}
	for _, a := range found {
		byType[a.Type] = a
	}
	if _, ok := byType["hermes"]; !ok {
		t.Fatalf("Discover: hermes не найден: %+v", found)
	}
	if _, ok := byType["openclaw"]; !ok {
		t.Fatalf("Discover: openclaw не найден: %+v", found)
	}

	// 2. Адаптеры и Registry — та же сборка, что в cmd/hearthd.
	t.Setenv(e2eHermesKeyEnv, e2eHermesKey)
	hAdapter, err := hermes.New(hermes.Config{
		BaseURL:   hermesSrv.URL,
		APIKeyEnv: e2eHermesKeyEnv,
	})
	if err != nil {
		t.Fatalf("hermes.New: %v", err)
	}
	ocAdapter, err := openclaw.New(openclaw.AdapterConfig{
		WSURL:        e2eWSURL(gwSrv.URL),
		GatewayToken: e2eGatewayToken,
		IdentityPath: filepath.Join(t.TempDir(), "openclaw-device.json"),
	})
	if err != nil {
		t.Fatalf("openclaw.New: %v", err)
	}
	defer ocAdapter.Close()

	reg := adapter.NewRegistry()
	reg.Register(hAdapter)
	reg.Register(ocAdapter)
	if got := len(reg.List()); got != 2 {
		t.Fatalf("Registry.List: %d агентов, want 2", got)
	}
	hAgent, err := reg.Get("hermes")
	if err != nil {
		t.Fatalf("Registry.Get(hermes): %v", err)
	}
	oAgent, err := reg.Get("openclaw")
	if err != nil {
		t.Fatalf("Registry.Get(openclaw): %v", err)
	}

	// 3. Hermes: online, Chat => "Hi", непустые Sessions.
	if st, err := hAgent.Status(ctx); err != nil || st != "online" {
		t.Fatalf("hermes Status = (%q, %v), want (online, nil)", st, err)
	}
	stream, err := hAgent.Chat(ctx, adapter.ChatRequest{SessionID: "sess-e2e-1", Text: "привет"})
	if err != nil {
		t.Fatalf("hermes Chat: %v", err)
	}
	if got := e2eCollectStream(t, stream); got != "Hi" {
		t.Fatalf("hermes Chat = %q, want %q", got, "Hi")
	}
	hSessions, err := hAgent.Sessions(ctx)
	if err != nil {
		t.Fatalf("hermes Sessions: %v", err)
	}
	if len(hSessions) == 0 {
		t.Fatal("hermes Sessions: пусто")
	}
	if hSessions[0].ID != "sess-e2e-1" {
		t.Errorf("hermes Sessions[0].ID = %q, want sess-e2e-1", hSessions[0].ID)
	}

	// 4. OpenClaw: ленивый connect при первом Chat => "OK", затем online и Sessions.
	stream, err = oAgent.Chat(ctx, adapter.ChatRequest{SessionID: "sess-e2e-1", Text: "привет"})
	if err != nil {
		t.Fatalf("openclaw Chat: %v", err)
	}
	if got := e2eCollectStream(t, stream); got != "OK" {
		t.Fatalf("openclaw Chat = %q, want %q", got, "OK")
	}
	if st, err := oAgent.Status(ctx); err != nil || st != "online" {
		t.Fatalf("openclaw Status = (%q, %v), want (online, nil)", st, err)
	}
	oSessions, err := oAgent.Sessions(ctx)
	if err != nil {
		t.Fatalf("openclaw Sessions: %v", err)
	}
	if len(oSessions) == 0 {
		t.Fatal("openclaw Sessions: пусто")
	}
	if oSessions[0].ID != "sess-e2e-1" {
		t.Errorf("openclaw Sessions[0].ID = %q, want sess-e2e-1", oSessions[0].ID)
	}

	// 5. Остановка фейковых серверов: hermes => offline; openclaw => ошибка
	// при новом Chat. Паник быть не должно (тест упал бы сам).
	hermesSrv.shutdown()
	if st, _ := hAgent.Status(ctx); st != "offline" {
		t.Errorf("hermes Status после остановки сервера = %q, want offline", st)
	}

	gwSrv.shutdown()
	deadCtx, deadCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer deadCancel()
	stream, err = oAgent.Chat(deadCtx, adapter.ChatRequest{SessionID: "sess-e2e-1", Text: "привет"})
	if err == nil {
		for {
			_, rerr := stream.Recv()
			if rerr != nil {
				err = rerr
				break
			}
		}
	}
	if err == nil {
		t.Fatal("openclaw Chat после остановки gateway: want ошибку, got nil")
	}
	t.Logf("openclaw Chat после остановки gateway завершился ошибкой (ожидаемо): %v", err)

	// Status(openclaw) после остановки gateway должен сойтись к offline:
	// reader-гортина заметила обрыв соединения. Короткий ополл на гонку —
	// конвергенция занимает миллисекунды (ревью Task 6, Minor).
	offlineDeadline := time.Now().Add(2 * time.Second)
	for {
		st, _ := oAgent.Status(ctx)
		if st == "offline" {
			break
		}
		if time.Now().After(offlineDeadline) {
			t.Errorf("openclaw Status после остановки gateway = %q, want offline", st)
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
}
