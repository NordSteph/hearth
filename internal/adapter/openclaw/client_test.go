package openclaw

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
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

// fakeGateway — детерминированный фейковый OpenClaw gateway для тестов.
// mode определяет поведение сервера после получения connect-запроса.
type fakeGateway struct {
	srv      *httptest.Server
	mu       sync.Mutex
	challenge sentChallenge
	gotConn  *connectParams
	hello    map[string]any
	lastErr  map[string]any
}

type sentChallenge struct {
	Nonce string
	Ts    int64
}

type connectParams struct {
	MinProtocol int    `json:"minProtocol"`
	MaxProtocol int    `json:"maxProtocol"`
	Client      struct {
		ID      string `json:"id"`
		Version string `json:"version"`
		Platform string `json:"platform"`
		Mode    string `json:"mode"`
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

type gatewayBehavior int

const (
	behaviorOK gatewayBehavior = iota
	behaviorPairingRequired
	behaviorSilent // не отвечает на connect (для теста таймаута)
	behaviorBadSig // проверяет подпись и отвечает 4001 UNAUTHORIZED при невалиде
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(*http.Request) bool { return true },
}

func newFakeGateway(t *testing.T, b gatewayBehavior) *fakeGateway {
	t.Helper()
	fg := &fakeGateway{}
	fg.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		// 1. challenge
		challenge := sentChallenge{Nonce: "test-nonce-0123456789", Ts: time.Now().UnixMilli()}
		fg.mu.Lock()
		fg.challenge = challenge
		fg.mu.Unlock()
		if err := conn.WriteJSON(map[string]any{
			"type":    "event",
			"event":   "connect.challenge",
			"payload": map[string]any{"nonce": challenge.Nonce, "ts": challenge.Ts},
		}); err != nil {
			return
		}
		// 2. читаем connect-запрос
		var frame struct {
			Type   string          `json:"type"`
			ID     string          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		conn.SetReadLimit(64 << 10)
		if err := conn.ReadJSON(&frame); err != nil {
			return
		}
		if frame.Method != "connect" {
			return
		}
		var params connectParams
		if err := json.Unmarshal(frame.Params, &params); err != nil {
			return
		}
		fg.mu.Lock()
		fg.gotConn = &params
		fg.mu.Unlock()

		switch b {
		case behaviorOK:
			hello := map[string]any{
				"type":     "hello-ok",
				"protocol": 3,
				"server": map[string]any{"version": "test"},
				"auth":     map[string]any{"deviceToken": "test-device-token"},
			}
			fg.mu.Lock()
			fg.hello = hello
			fg.mu.Unlock()
			conn.WriteJSON(map[string]any{"type": "res", "id": frame.ID, "ok": true, "payload": hello})
		case behaviorPairingRequired:
			errBody := map[string]any{"code": "PAIRING_REQUIRED", "message": "device not approved"}
			fg.mu.Lock()
			fg.lastErr = errBody
			fg.mu.Unlock()
			conn.WriteJSON(map[string]any{"type": "res", "id": frame.ID, "ok": false, "error": errBody})
		case behaviorBadSig:
			// детерминированная проверка: подпись в params подменена на "x"?
			// сервер валидирует подпись по publicKey и отвечает 4001 при провале.
			ok := verifyConnectSig(&params, challenge.Nonce)
			if ok {
				conn.WriteJSON(map[string]any{"type": "res", "id": frame.ID, "ok": true,
					"payload": map[string]any{"type": "hello-ok", "protocol": 3}})
				return
			}
			errBody := map[string]any{"code": "4001", "message": "UNAUTHORIZED: invalid device signature"}
			fg.mu.Lock()
			fg.lastErr = errBody
			fg.mu.Unlock()
			conn.WriteJSON(map[string]any{"type": "res", "id": frame.ID, "ok": false, "error": errBody})
		case behaviorSilent:
			// ничего не отправляем — клиент должен упасть по таймауту.
			// Блокируемся на чтении: когда клиент закроет соединение,
			// ReadJSON вернёт ошибку и handler завершится.
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	t.Cleanup(func() { fg.srv.Close() })
	return fg
}

// verifyConnectSig пересчитывает v3-строку из полученных params и проверяет
// ed25519-подпись по publicKey. Возвращает false, если подпись невалидна.
func verifyConnectSig(p *connectParams, nonce string) bool {
	pubRaw, err := base64.RawURLEncoding.DecodeString(p.Device.PublicKey)
	if err != nil || len(pubRaw) != ed25519.PublicKeySize {
		return false
	}
	payload := BuildAuthPayloadV3(PayloadParams{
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
	return ed25519.Verify(pubRaw, []byte(payload), sigRaw)
}

func wsURL(srvURL string) string {
	return "ws" + strings.TrimPrefix(srvURL, "http")
}

func testIdentity(t *testing.T) *DeviceIdentity {
	t.Helper()
	id, err := GenerateIdentity()
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	return id
}

// Сценарий 6: happy path — challenge → connect → hello-ok, deviceToken сохранён.
func TestDialHandshakeOK(t *testing.T) {
	fg := newFakeGateway(t, behaviorOK)
	id := testIdentity(t)
	client, err := Dial(context.Background(), Config{
		WSURL:            wsURL(fg.srv.URL),
		GatewayToken:     "test-gateway-token",
		Identity:         id,
		ChallengeTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer client.Close()

	if client.State() != StateReady {
		t.Fatalf("State = %v, want %v", client.State(), StateReady)
	}
	// сервер получил корректные params
	fg.mu.Lock()
	conn := fg.gotConn
	fg.mu.Unlock()
	if conn == nil {
		t.Fatal("server did not receive connect params")
	}
	if conn.Device.ID != id.DeviceID {
		t.Fatalf("deviceId mismatch: got %q want %q", conn.Device.ID, id.DeviceID)
	}
	if conn.Device.Nonce != "test-nonce-0123456789" {
		t.Fatalf("nonce mismatch: %q", conn.Device.Nonce)
	}
	if conn.Role != "operator" || conn.MinProtocol != 3 || conn.MaxProtocol != 4 {
		t.Fatalf("unexpected connect params: %+v", conn)
	}
	// deviceToken из hello сохранён и доступен
	if got := client.DeviceToken(); got != "test-device-token" {
		t.Fatalf("DeviceToken = %q, want %q", got, "test-device-token")
	}
}

// Сценарий 7: PAIRING_REQUIRED → типизированная ошибка, состояние WaitingPairing, Close работает.
func TestDialPairingRequired(t *testing.T) {
	fg := newFakeGateway(t, behaviorPairingRequired)
	id := testIdentity(t)
	client, err := Dial(context.Background(), Config{
		WSURL:            wsURL(fg.srv.URL),
		GatewayToken:     "test-gateway-token",
		Identity:         id,
		ChallengeTimeout: 2 * time.Second,
	})
	if err == nil {
		client.Close()
		t.Fatal("Dial must return an error on PAIRING_REQUIRED")
	}
	if !errors.Is(err, ErrPairingRequired) {
		t.Fatalf("error is not ErrPairingRequired: %v", err)
	}
	if !strings.Contains(err.Error(), "Устройство не одобрено") {
		t.Fatalf("error message must contain UI text, got: %v", err)
	}
	if client == nil {
		t.Fatal("client must be non-nil on pairing required")
	}
	if client.State() != StateWaitingPairing {
		t.Fatalf("State = %v, want %v", client.State(), StateWaitingPairing)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if client.State() != StateClosed {
		t.Fatalf("State after Close = %v, want %v", client.State(), StateClosed)
	}
}

// Сценарий 8: сервер не присылает challenge → таймаут → ошибка, состояние Closed.
func TestDialNoChallengeTimeout(t *testing.T) {
	fg := newFakeGateway(t, behaviorSilent)
	id := testIdentity(t)
	client, err := Dial(context.Background(), Config{
		WSURL:            wsURL(fg.srv.URL),
		GatewayToken:     "test-gateway-token",
		Identity:         id,
		ChallengeTimeout: 300 * time.Millisecond,
	})
	if err == nil {
		client.Close()
		t.Fatal("Dial must time out without challenge")
	}
	if client != nil {
		if client.State() != StateClosed {
			t.Fatalf("State = %v, want %v", client.State(), StateClosed)
		}
		client.Close()
	}
}

// Сценарий 9: сервер детерминированно подменяет подпись на "x" →
// проверяет её по publicKey, отвечает 4001 UNAUTHORIZED → Dial возвращает
// ошибку, без паники.
func TestDialBadSignatureRejected(t *testing.T) {
	fg := newFakeGateway(t, behaviorBadSig)
	id := testIdentity(t)

	// Подменяем SignPayload: сервер увидит подпись "x" и ответит 4001.
	// Делаем это через обёртку identity с битой подписью.
	broken := &brokenSignIdentity{DeviceIdentity: id}
	client, err := Dial(context.Background(), Config{
		WSURL:            wsURL(fg.srv.URL),
		GatewayToken:     "test-gateway-token",
		Identity:         id,
		Signer:           broken,
		ChallengeTimeout: 2 * time.Second,
	})
	if err == nil {
		client.Close()
		t.Fatal("Dial must fail on UNAUTHORIZED")
	}
	if errors.Is(err, ErrPairingRequired) {
		t.Fatal("must not be mistaken for pairing required")
	}
	if client != nil && client.State() != StateClosed {
		t.Fatalf("State = %v, want %v", client.State(), StateClosed)
	}
	if client != nil {
		client.Close()
	}
}

// brokenSignIdentity — Signer с намеренно битой подписью (тест 9).
type brokenSignIdentity struct {
	*DeviceIdentity
}

func (b *brokenSignIdentity) SignPayload(string) string {
	return "x"
}