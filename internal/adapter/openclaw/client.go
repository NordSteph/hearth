package openclaw

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	// maxFrameSize — лимит кадра gateway 64 КиБ.
	maxFrameSize = 64 << 10
	// defaultChallengeTimeout — сколько ждать connect.challenge по умолчанию.
	defaultChallengeTimeout = 10 * time.Second
	// requestID — id connect-запроса (v1.0: один запрос на соединение).
	requestID = "1"
)

// ErrPairingRequired — устройство не одобрено на gateway. Текст ошибки
// пригоден для показа в UI как есть.
var ErrPairingRequired = errors.New("openclaw: Устройство не одобрено: выполните approval на сервере")

// State — состояние клиента handshake.
type State int

const (
	// StateConnecting — соединение установлено, ждём challenge/hello.
	StateConnecting State = iota
	// StateReady — handshake завершён (hello-ok).
	StateReady
	// StateWaitingPairing — gateway ответил PAIRING_REQUIRED; ждём approval.
	StateWaitingPairing
	// StateClosed — соединение закрыто (успешно или после ошибки).
	StateClosed
)

func (s State) String() string {
	switch s {
	case StateConnecting:
		return "connecting"
	case StateReady:
		return "ready"
	case StateWaitingPairing:
		return "waiting_pairing"
	case StateClosed:
		return "closed"
	default:
		return "unknown"
	}
}

// Signer — интерфейс подписи device-блока. *DeviceIdentity его реализует;
// подмена нужна только для тестов.
type Signer interface {
	SignPayload(payload string) string
}

// Config — параметры подключения к OpenClaw gateway.
type Config struct {
	// WSURL — адрес gateway, например ws://127.0.0.1:18789.
	WSURL string
	// GatewayToken — bootstrap-токен gateway (может быть пустым, если
	// используется deviceToken). В тексты ошибок не попадает.
	GatewayToken string
	// Identity — ключевая пара устройства (deviceId/publicKey).
	Identity *DeviceIdentity
	// Signer — переопределение подписанта (опционально; по умолчанию Identity).
	Signer Signer
	// ChallengeTimeout — таймаут ожидания connect.challenge и ответа на
	// connect-запрос. 0 ⇒ defaultChallengeTimeout.
	ChallengeTimeout time.Duration
	// TokenPath — путь к файлу персиста deviceToken (создаётся с 0600).
	// Пустая строка — не персистить.
	TokenPath string
	// Dialer — кастомный websocket-диалер (опционально).
	Dialer *websocket.Dialer
}

// Client — активное соединение с gateway после (или во время) handshake.
type Client struct {
	mu          sync.Mutex
	conn        *websocket.Conn
	cfg         Config
	signer      Signer
	state       State
	deviceToken string
}

// State возвращает текущее состояние клиента.
func (c *Client) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// DeviceToken возвращает deviceToken, полученный в hello-ok (пустая строка,
// если gateway его не выдал). Значение не логируется и не включается в ошибки.
func (c *Client) DeviceToken() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.deviceToken
}

// Close закрывает соединение и переводит клиента в StateClosed.
// Повторный вызов безопасен.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == StateClosed {
		return nil
	}
	c.state = StateClosed
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// wireFrame — общий кадр gateway (req/res/event).
type wireFrame struct {
	Type    string          `json:"type"`
	ID      string          `json:"id,omitempty"`
	Event   string          `json:"event,omitempty"`
	OK      *bool           `json:"ok,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Error   *wireError      `json:"error,omitempty"`
}

type wireError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Dial устанавливает соединение с gateway и выполняет handshake:
// connect.challenge → connect-req (подпись v3) → hello-ok либо
// PAIRING_REQUIRED. При успехе возвращает клиент в StateReady; при
// PAIRING_REQUIRED — клиент в StateWaitingPairing и ошибку
// ErrPairingRequired (соединение остаётся открытым до Close); при прочих
// ошибках — клиент в StateClosed и ошибку.
func Dial(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.Identity == nil {
		return nil, errors.New("openclaw: Config.Identity обязателен")
	}
	signer := cfg.Signer
	if signer == nil {
		signer = cfg.Identity
	}
	timeout := cfg.ChallengeTimeout
	if timeout <= 0 {
		timeout = defaultChallengeTimeout
	}

	dialer := cfg.Dialer
	if dialer == nil {
		dialer = websocket.DefaultDialer
	}
	conn, _, err := dialer.DialContext(ctx, cfg.WSURL, nil)
	if err != nil {
		return nil, fmt.Errorf("openclaw: dial %s: %w", cfg.WSURL, err)
	}
	conn.SetReadLimit(maxFrameSize)

	c := &Client{conn: conn, cfg: cfg, signer: signer, state: StateConnecting}

	// Восстанавливаем ранее сохранённый deviceToken (не печатаем).
	if cfg.TokenPath != "" {
		if tok, rerr := loadTokenFile(cfg.TokenPath); rerr == nil && tok != "" {
			c.deviceToken = tok
		}
	}

	// 1. Ждём connect.challenge.
	nonce, signedAtMs, err := waitChallenge(conn, timeout)
	if err != nil {
		c.closeLocked()
		return c, err
	}

	// 2. Отправляем connect-запрос.
	if err := c.sendConnect(nonce, signedAtMs); err != nil {
		c.closeLocked()
		return c, err
	}

	// 3. Ждём ответ на connect.
	frame, err := waitResponse(conn, timeout)
	if err != nil {
		c.closeLocked()
		return c, err
	}

	if frame.OK != nil && *frame.OK {
		if err := c.handleHello(frame.Payload); err != nil {
			c.closeLocked()
			return c, err
		}
		return c, nil
	}

	// Ошибка.
	code := ""
	msg := ""
	if frame.Error != nil {
		code = frame.Error.Code
		msg = frame.Error.Message
	}
	if code == "PAIRING_REQUIRED" {
		c.mu.Lock()
		c.state = StateWaitingPairing
		c.mu.Unlock()
		return c, fmt.Errorf("%w (code=%s, message=%s)", ErrPairingRequired, code, msg)
	}
	c.closeLocked()
	return c, fmt.Errorf("openclaw: connect rejected: code=%s message=%s", code, msg)
}

// closeLocked — закрытие соединения без захвата мьютекса (вызывается из
// Dial, где мьютекс ещё не удерживается).
func (c *Client) closeLocked() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state = StateClosed
	if c.conn != nil {
		c.conn.Close()
	}
}

// waitChallenge читает кадры до первого события connect.challenge.
func waitChallenge(conn *websocket.Conn, timeout time.Duration) (nonce string, signedAtMs int64, err error) {
	deadline := time.Now().Add(timeout)
	for {
		if err := conn.SetReadDeadline(deadline); err != nil {
			return "", 0, fmt.Errorf("openclaw: set read deadline: %w", err)
		}
		var f wireFrame
		if err := conn.ReadJSON(&f); err != nil {
			if ne, ok := err.(netError); ok && ne.Timeout() {
				return "", 0, errors.New("openclaw: timeout waiting for connect.challenge")
			}
			return "", 0, fmt.Errorf("openclaw: read challenge: %w", err)
		}
		if f.Type != "event" || f.Event != "connect.challenge" {
			continue
		}
		var payload struct {
			Nonce string `json:"nonce"`
			Ts    int64  `json:"ts"`
		}
		if err := json.Unmarshal(f.Payload, &payload); err != nil {
			return "", 0, fmt.Errorf("openclaw: parse challenge payload: %w", err)
		}
		if payload.Nonce == "" {
			return "", 0, errors.New("openclaw: challenge without nonce")
		}
		return payload.Nonce, payload.Ts, nil
	}
}

// netError — минимальный интерфейс сетевых ошибок для проверки таймаута
// (избегаем прямой зависимости от конкретного типа gorilla).
type netError interface {
	Timeout() bool
}

// sendConnect строит и отправляет connect-запрос с device-блоком и подписью v3.
func (c *Client) sendConnect(nonce string, signedAtMs int64) error {
	scopes := NormalizeScopes([]string{"operator.read", "operator.write"})
	auth := map[string]any{}
	if c.deviceToken != "" {
		// v1.0-упрощение: при наличии сохранённого deviceToken шлём его,
		// device-блок по-прежнему подписываем.
		auth["deviceToken"] = c.deviceToken
	} else if c.cfg.GatewayToken != "" {
		auth["token"] = c.cfg.GatewayToken
	}

	tokenField := c.cfg.GatewayToken
	payloadStr := BuildAuthPayloadV3(PayloadParams{
		DeviceID:     c.cfg.Identity.DeviceID,
		ClientID:     ClientID,
		ClientMode:   ClientMode,
		Role:         "operator",
		Scopes:       scopes,
		SignedAtMs:   signedAtMs,
		Token:        tokenField,
		Nonce:        nonce,
		Platform:     Platform,
		DeviceFamily: Platform,
	})

	req := map[string]any{
		"type":   "req",
		"id":     requestID,
		"method": "connect",
		"params": map[string]any{
			"minProtocol": MinProtocol,
			"maxProtocol": MaxProtocol,
			"client": map[string]any{
				"id":       ClientID,
				"version":  ClientVersion,
				"platform": Platform,
				"mode":     ClientMode,
			},
			"role":   "operator",
			"scopes": scopes,
			"auth":   auth,
			"device": map[string]any{
				"id":        c.cfg.Identity.DeviceID,
				"publicKey": c.cfg.Identity.PublicB64,
				"signature": c.signer.SignPayload(payloadStr),
				"signedAt":  signedAtMs,
				"nonce":     nonce,
			},
		},
	}
	if err := c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return fmt.Errorf("openclaw: set write deadline: %w", err)
	}
	if err := c.conn.WriteJSON(req); err != nil {
		return fmt.Errorf("openclaw: send connect: %w", err)
	}
	return nil
}

// waitResponse читает кадры до ответа res на наш connect-запрос.
func waitResponse(conn *websocket.Conn, timeout time.Duration) (*wireFrame, error) {
	deadline := time.Now().Add(timeout)
	for {
		if err := conn.SetReadDeadline(deadline); err != nil {
			return nil, fmt.Errorf("openclaw: set read deadline: %w", err)
		}
		var f wireFrame
		if err := conn.ReadJSON(&f); err != nil {
			if ne, ok := err.(netError); ok && ne.Timeout() {
				return nil, errors.New("openclaw: timeout waiting for connect response")
			}
			return nil, fmt.Errorf("openclaw: read response: %w", err)
		}
		if f.Type != "res" {
			continue
		}
		if f.ID != requestID {
			continue
		}
		return &f, nil
	}
}

// helloPayload — содержимое payload успешного hello-ok (поля protocol и
// auth опциональны).
type helloPayload struct {
	Type     string `json:"type"`
	Protocol int    `json:"protocol"`
	Auth     *struct {
		DeviceToken string `json:"deviceToken"`
	} `json:"auth"`
}

// handleHello обрабатывает успешный ответ: проверяет type=hello-ok и
// protocol (3–4, если сервер его заявил), сохраняет deviceToken (в память
// и, если задан TokenPath, в файл 0600).
func (c *Client) handleHello(payload json.RawMessage) error {
	var hp helloPayload
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &hp); err != nil {
			return fmt.Errorf("openclaw: parse hello payload: %w", err)
		}
	}
	if hp.Type != "" && hp.Type != "hello-ok" {
		return fmt.Errorf("openclaw: unexpected hello type %q", hp.Type)
	}
	// Диапазон протокола: заявленный (ненулевой) protocol обязан быть в
	// MinProtocol..MaxProtocol. Нулевой/отсутствующий принимаем для
	// совместимости с серверами, не заявляющим protocol (ревью Task 4 M2).
	if hp.Protocol != 0 && (hp.Protocol < MinProtocol || hp.Protocol > MaxProtocol) {
		return fmt.Errorf("openclaw: unsupported protocol %d (supported %d-%d)",
			hp.Protocol, MinProtocol, MaxProtocol)
	}
	if hp.Auth != nil && hp.Auth.DeviceToken != "" {
		c.mu.Lock()
		c.deviceToken = hp.Auth.DeviceToken
		c.mu.Unlock()
		if c.cfg.TokenPath != "" {
			if err := saveTokenFile(c.cfg.TokenPath, hp.Auth.DeviceToken); err != nil {
				return err
			}
		}
	}
	c.mu.Lock()
	c.state = StateReady
	c.mu.Unlock()
	return nil
}

// saveTokenFile сохраняет deviceToken в файл с правами 0600.
func saveTokenFile(path, token string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("openclaw: create token file %s: %w", path, err)
	}
	if _, err := f.WriteString(token); err != nil {
		f.Close()
		return fmt.Errorf("openclaw: write token file %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("openclaw: close token file %s: %w", path, err)
	}
	return nil
}

// loadTokenFile читает deviceToken из файла; отсутствие файла — не ошибка.
func loadTokenFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", fmt.Errorf("openclaw: read token file %s: %w", path, err)
	}
	return string(data), nil
}
