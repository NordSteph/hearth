// Package hermes реализует адаптер локального Hermes Agent (REST + SSE)
// поверх контракта internal/adapter.Agent.
//
// Пакет использует только stdlib и ничего не логирует: Bearer-токен
// читается из переменной окружения (имя задано в Config.APIKeyEnv),
// значение ключа нигде не печатается и не попадает в тексты ошибок.
package hermes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/NordSteph/hearth/internal/adapter"
)

const (
	// defaultRequestTimeout применяется к запросам вне стрима (health,
	// сессии, скилы). Chat-стрим идёт без таймаута клиента и управляется
	// только контекстом.
	defaultRequestTimeout = 30 * time.Second

	// sessionsLimit — пагинация v1.0: limit=100, один запрос.
	sessionsLimit = 100

	// titleRunes — заголовок новой сессии обрезается до первых N рун текста.
	titleRunes = 40
)

// Config описывает подключение к Hermes Agent.
type Config struct {
	BaseURL    string       // http://127.0.0.1:8642
	APIKeyEnv  string       // имя ENV с Bearer-токеном, напр. HEARTH_HERMES_API_KEY
	AgentID    string       // ID() адаптера, напр. "hermes"
	AgentName  string       // Name(), напр. "Hermes"
	HTTPClient *http.Client // опционально; дефолт — клиент с таймаутом 30s вне стрима
}

// Skill — навык Hermes (GET /v1/skills).
type Skill struct {
	Name        string
	Description string
	Category    string
}

// SkillProvider — опциональное расширение адаптера: список навыков.
type SkillProvider interface {
	Skills(ctx context.Context) ([]Skill, error)
}

// Adapter реализует adapter.Agent и hermes.SkillProvider; safe for
// concurrent use.
type Adapter struct {
	cfg          Config
	client       *http.Client // запросы вне стрима
	streamClient *http.Client // chat-стрим: без таймаута клиента
}

var (
	_ adapter.Agent = (*Adapter)(nil)
	_ SkillProvider = (*Adapter)(nil)
)

// New валидирует конфиг и наличие ключа в ENV. Токен читается из ENV
// при каждом запросе, так что его исчезновение в рантайме обрабатывается
// без паники (Status => auth_error, остальные методы => ошибка).
func New(cfg Config) (*Adapter, error) {
	if strings.TrimSpace(cfg.BaseURL) == "" {
		return nil, errors.New("hermes: BaseURL is required")
	}
	if cfg.APIKeyEnv == "" {
		return nil, errors.New("hermes: APIKeyEnv is required")
	}
	if os.Getenv(cfg.APIKeyEnv) == "" {
		return nil, fmt.Errorf("hermes: environment variable %s is unset or empty", cfg.APIKeyEnv)
	}

	a := &Adapter{cfg: cfg}
	a.cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if a.cfg.AgentID == "" {
		a.cfg.AgentID = "hermes"
	}
	if a.cfg.AgentName == "" {
		a.cfg.AgentName = "Hermes"
	}

	if cfg.HTTPClient != nil {
		a.client = cfg.HTTPClient
		// Стрим не должен обрываться таймаутом клиента: переиспользуем
		// только Transport; управление живёт в контексте запроса.
		a.streamClient = &http.Client{Transport: cfg.HTTPClient.Transport}
	} else {
		a.client = &http.Client{Timeout: defaultRequestTimeout}
		a.streamClient = &http.Client{}
	}
	return a, nil
}

// ID возвращает идентификатор адаптера (Cfg.AgentID, по умолчанию "hermes").
func (a *Adapter) ID() string { return a.cfg.AgentID }

// Name возвращает человекочитаемое имя адаптера (Cfg.AgentName, по умолчанию "Hermes").
func (a *Adapter) Name() string { return a.cfg.AgentName }

// apiKey читает Bearer-токен из ENV при каждом вызове. Значение ключа
// никогда не логируется и не включается в тексты ошибок.
func (a *Adapter) apiKey() (string, error) {
	v := os.Getenv(a.cfg.APIKeyEnv)
	if v == "" {
		return "", fmt.Errorf("hermes: API key is unset or empty in environment variable %s", a.cfg.APIKeyEnv)
	}
	return v, nil
}

// newRequest строит авторизованный запрос к API Hermes.
func (a *Adapter) newRequest(ctx context.Context, method, path string, body []byte) (*http.Request, error) {
	key, err := a.apiKey()
	if err != nil {
		return nil, err
	}
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.cfg.BaseURL+path, rdr)
	if err != nil {
		return nil, fmt.Errorf("hermes: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

// Status проверяет живость Hermes: GET /health.
// 200 => "online"; 401/403 или отсутствующий ключ => "auth_error";
// прочее => "offline".
func (a *Adapter) Status(ctx context.Context) (string, error) {
	if _, err := a.apiKey(); err != nil {
		return "auth_error", nil
	}
	req, err := a.newRequest(ctx, http.MethodGet, "/health", nil)
	if err != nil {
		return "offline", err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return "offline", fmt.Errorf("hermes: health check: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	switch resp.StatusCode {
	case http.StatusOK:
		return "online", nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return "auth_error", nil
	default:
		return "offline", nil
	}
}

// Sessions возвращает список сессий (GET /api/sessions?limit=100&offset=0).
// Парсер толерантен: ответ — массив объектов или объект с полем items/sessions/data.
func (a *Adapter) Sessions(ctx context.Context) ([]adapter.SessionInfo, error) {
	path := fmt.Sprintf("/api/sessions?limit=%d&offset=0", sessionsLimit)
	req, err := a.newRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("hermes: list sessions: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, fmt.Errorf("hermes: list sessions: read body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("hermes: list sessions: unexpected status %d", resp.StatusCode)
	}

	arr, err := decodeArray(body, "items", "sessions", "data")
	if err != nil {
		return nil, fmt.Errorf("hermes: list sessions: %w", err)
	}

	out := make([]adapter.SessionInfo, 0, len(arr))
	for _, raw := range arr {
		var w sessionWire
		if err := json.Unmarshal(raw, &w); err != nil {
			continue // пропускаем битые элементы
		}
		si := adapter.SessionInfo{ID: w.ID, Title: w.Title}
		if w.UpdatedAt != "" {
			if t, terr := time.Parse(time.RFC3339, w.UpdatedAt); terr == nil {
				si.UpdatedAt = t
			}
		}
		out = append(out, si)
	}
	return out, nil
}

type sessionWire struct {
	ID        string `json:"id"`
	Title     string `json:"title"`
	UpdatedAt string `json:"updated_at"`
}

// Chat начинает ход в сессии. Если SessionID пуст — сначала создаётся новая
// сессия (POST /api/sessions, заголовок = первые 40 рун текста), затем
// открывается SSE-стрим POST /api/sessions/{id}/chat/stream.
//
// Чанки assistant.delta отдаются как есть; tool.* и commentary игнорируются;
// run.completed завершает поток io.EOF; run.failed/run.cancelled — ошибкой
// с сообщением из события.
func (a *Adapter) Chat(ctx context.Context, req adapter.ChatRequest) (adapter.Stream, error) {
	sessionID := req.SessionID
	if sessionID == "" {
		var err error
		sessionID, err = a.createSession(ctx, req.Text)
		if err != nil {
			return nil, err
		}
	}

	payload, err := json.Marshal(map[string]string{"input": req.Text})
	if err != nil {
		return nil, fmt.Errorf("hermes: chat: encode payload: %w", err)
	}

	// Стрим управляется отдельным контекстом: Close() отменяет запрос,
	// отмена родительского ctx отменяет стрим (Recv вернёт ctx.Err()).
	reqCtx, cancel := context.WithCancel(ctx)
	path := "/api/sessions/" + url.PathEscape(sessionID) + "/chat/stream"

	httpReq, err := a.newRequest(reqCtx, http.MethodPost, path, payload)
	if err != nil {
		cancel()
		return nil, err
	}
	httpReq.Header.Set("Accept", "text/event-stream")

	resp, err := a.streamClient.Do(httpReq)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("hermes: chat: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		// Тело ответа намеренно не читаем и не включаем в ошибку: она
		// может уйти в удалённый UI (ревью Task 2 M1). Детали — в логах
		// сервера; в ошибке — только статус, как в остальных методах.
		resp.Body.Close()
		cancel()
		return nil, fmt.Errorf("hermes: chat: unexpected status %d", resp.StatusCode)
	}
	return newSSEStream(reqCtx, cancel, resp.Body), nil
}

// createSession создаёт сессию и возвращает её id.
func (a *Adapter) createSession(ctx context.Context, text string) (string, error) {
	title := []rune(text)
	if len(title) > titleRunes {
		title = title[:titleRunes]
	}
	payload, err := json.Marshal(map[string]string{"title": string(title)})
	if err != nil {
		return "", fmt.Errorf("hermes: create session: encode payload: %w", err)
	}

	req, err := a.newRequest(ctx, http.MethodPost, "/api/sessions", payload)
	if err != nil {
		return "", err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("hermes: create session: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", fmt.Errorf("hermes: create session: read body: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("hermes: create session: unexpected status %d", resp.StatusCode)
	}
	return extractID(body)
}

// extractID достаёт id из ответа создания сессии: верхний уровень или
// вложенные session/data/result.
func extractID(body []byte) (string, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		return "", fmt.Errorf("hermes: create session: malformed response: %w", err)
	}
	if raw, ok := obj["id"]; ok {
		if id, err := rawIDString(raw); err == nil {
			return id, nil
		}
	}
	for _, key := range []string{"session", "data", "result"} {
		raw, ok := obj[key]
		if !ok {
			continue
		}
		var sub map[string]json.RawMessage
		if json.Unmarshal(raw, &sub) != nil {
			continue
		}
		if idRaw, ok := sub["id"]; ok {
			if id, err := rawIDString(idRaw); err == nil {
				return id, nil
			}
		}
	}
	return "", errors.New("hermes: create session: response contains no id")
}

// rawIDString приводит id из JSON к строке (string или число). Числа
// разбираются как json.Number: литерал сохраняется дословно, поэтому
// гигантские integer-ид (>2^53) не теряют точность (в отличие от float64).
func rawIDString(raw json.RawMessage) (string, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil && s != "" {
		return s, nil
	}
	var n json.Number
	if err := json.Unmarshal(raw, &n); err == nil && n.String() != "" {
		return n.String(), nil
	}
	return "", fmt.Errorf("hermes: malformed id: %s", strings.TrimSpace(string(raw)))
}

// Skills возвращает список навыков Hermes (GET /v1/skills).
// Парсер толерантен: массив объектов или объект с полем skills/items/data.
func (a *Adapter) Skills(ctx context.Context) ([]Skill, error) {
	req, err := a.newRequest(ctx, http.MethodGet, "/v1/skills", nil)
	if err != nil {
		return nil, err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("hermes: list skills: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, fmt.Errorf("hermes: list skills: read body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("hermes: list skills: unexpected status %d", resp.StatusCode)
	}

	arr, err := decodeArray(body, "skills", "items", "data")
	if err != nil {
		return nil, fmt.Errorf("hermes: list skills: %w", err)
	}

	out := make([]Skill, 0, len(arr))
	for _, raw := range arr {
		var w skillWire
		if err := json.Unmarshal(raw, &w); err != nil {
			continue // пропускаем битые элементы
		}
		out = append(out, Skill{Name: w.Name, Description: w.Description, Category: w.Category})
	}
	return out, nil
}

type skillWire struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Category    string `json:"category"`
}

// decodeArray вытаскивает массив элементов из тела ответа: сам массив или
// объект с одним из preferredKeys.
func decodeArray(body []byte, preferredKeys ...string) ([]json.RawMessage, error) {
	var direct []json.RawMessage
	if err := json.Unmarshal(body, &direct); err == nil {
		return direct, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		return nil, fmt.Errorf("malformed list response: %w", err)
	}
	for _, key := range preferredKeys {
		raw, ok := obj[key]
		if !ok {
			continue
		}
		var arr []json.RawMessage
		if err := json.Unmarshal(raw, &arr); err == nil {
			return arr, nil
		}
	}
	return nil, fmt.Errorf("list response has no %s array", strings.Join(preferredKeys, "/"))
}
