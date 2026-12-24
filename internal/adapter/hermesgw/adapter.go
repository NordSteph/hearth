package hermesgw

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/gorilla/websocket"
)

// Config configures New.
type Config struct {
	// AttachCommand is the hermes executable used by the built-in CLI
	// attacher (default "hermes"). Ignored when Attacher is set.
	AttachCommand string
	// Attacher overrides the CLI attacher (tests, e2e).
	Attacher Attacher
	// Dialer overrides the WebSocket dialer.
	Dialer *websocket.Dialer
	// RPCTimeout bounds one request/response round (default 30s).
	RPCTimeout time.Duration
	// StreamTimeout bounds one chat turn (default 5m).
	StreamTimeout time.Duration
	// AgentID defaults to "hermes"; AgentName defaults to "Hermes".
	AgentID   string
	AgentName string
	// SessionsLimit bounds each session.list scope query (default 200).
	SessionsLimit int
}

// Adapter speaks the Hermes gateway WebSocket protocol (Hearth v1, stage
// 3). It replaces the old REST+SSE API-server adapter: session ids are
// Hermes-issued, and the transcript lives in Hermes, not in the Hearth
// store.
type Adapter struct {
	id            string
	name          string
	client        *Client
	streamTimeout time.Duration
	sessionsLimit int

	mu         sync.Mutex
	admissions map[string]string // session_id → последняя admission_id из prompt.submit
}

// New builds an adapter. No connection is made until the first call.
func New(cfg Config) (*Adapter, error) {
	id := cfg.AgentID
	if id == "" {
		id = "hermes"
	}
	name := cfg.AgentName
	if name == "" {
		name = "Hermes"
	}
	rpcTimeout := cfg.RPCTimeout
	if rpcTimeout <= 0 {
		rpcTimeout = defaultRPCTimeout
	}
	streamTimeout := cfg.StreamTimeout
	if streamTimeout <= 0 {
		streamTimeout = 5 * time.Minute
	}
	sessionsLimit := cfg.SessionsLimit
	if sessionsLimit <= 0 {
		sessionsLimit = 200
	}
	att := cfg.Attacher
	if att == nil {
		att = NewCLIAttacher(cfg.AttachCommand)
	}
	client, err := NewClient(ClientConfig{Attacher: att, Dialer: cfg.Dialer, RPCTimeout: rpcTimeout})
	if err != nil {
		return nil, err
	}
	return &Adapter{
		id:            id,
		name:          name,
		client:        client,
		streamTimeout: streamTimeout,
		sessionsLimit: sessionsLimit,
		admissions:    map[string]string{},
	}, nil
}

// ID implements adapter.Agent.
func (a *Adapter) ID() string { return a.id }

// Name implements adapter.Agent.
func (a *Adapter) Name() string { return a.name }

// Close shuts the underlying client down.
func (a *Adapter) Close() error { return a.client.Close() }

// Status implements adapter.Agent: one gateway ping. A transport or RPC
// failure yields "offline" plus the error (the hub maps errors to
// "offline" itself).
func (a *Adapter) Status(ctx context.Context) (string, error) {
	if _, err := a.client.Call(ctx, "ping", nil); err != nil {
		return "offline", fmt.Errorf("hermesgw: status: %w", err)
	}
	return "online", nil
}

// listRow is one session row of session.list (live or stored scope).
type listRow struct {
	SessionID string  `json:"session_id"`
	ID        string  `json:"id"`
	Title     string  `json:"title"`
	StartedAt float64 `json:"started_at"`
}

type listResult struct {
	Sessions []listRow `json:"sessions"`
}

// Sessions implements adapter.Agent: merges the live and stored scopes of
// session.list, newest first. The stored scope is best-effort: if it fails
// while live succeeds, the live list is returned anyway.
func (a *Adapter) Sessions(ctx context.Context) ([]adapter.SessionInfo, error) {
	live, liveErr := a.listScope(ctx, nil)
	stored, storedErr := a.listScope(ctx, map[string]any{"scope": "stored"})
	if liveErr != nil && storedErr != nil {
		return nil, fmt.Errorf("hermesgw: sessions: live: %v; stored: %v", liveErr, storedErr)
	}
	byID := make(map[string]adapter.SessionInfo)
	var order []string
	add := func(rows []listRow) {
		for _, row := range rows {
			sid := row.SessionID
			if sid == "" {
				sid = row.ID
			}
			if sid == "" {
				continue
			}
			if _, seen := byID[sid]; !seen {
				order = append(order, sid)
			}
			byID[sid] = adapter.SessionInfo{
				ID:        sid,
				Title:     row.Title,
				UpdatedAt: epochToTime(row.StartedAt),
			}
		}
	}
	add(live)
	add(stored)
	out := make([]adapter.SessionInfo, 0, len(order))
	for _, sid := range order {
		out = append(out, byID[sid])
	}
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].UpdatedAt.After(out[j].UpdatedAt)
	})
	return out, nil
}

func (a *Adapter) listScope(ctx context.Context, extra map[string]any) ([]listRow, error) {
	params := map[string]any{"limit": a.sessionsLimit}
	for k, v := range extra {
		params[k] = v
	}
	res, err := a.client.Call(ctx, "session.list", params)
	if err != nil {
		return nil, err
	}
	var out listResult
	if err := json.Unmarshal(res, &out); err != nil {
		return nil, fmt.Errorf("hermesgw: session.list: parse: %w", err)
	}
	return out.Sessions, nil
}

// CreateSession implements adapter.SessionCreator. Title deliberately NOT
// sent: the gateway resolves titled creates by title (title-as-identity,
// resolve_titled_session) and would merge distinct chats sharing an opening
// into one session — that merge is what broke probe5 acceptance test B
// (second chat got the first chat's sid, the store mirror hit the sessions.id
// primary key). hearth keeps its own titles in the store. A fresh request_id
// per create guarantees a unique session; a retry reuses it, and the gateway
// resumes the frozen request for an exact retry (idempotent create).
func (a *Adapter) CreateSession(ctx context.Context, _ string) (string, error) {
	requestID, err := newRequestID()
	if err != nil {
		return "", fmt.Errorf("hermesgw: create session: %w", err)
	}
	params := map[string]any{"request_id": requestID}
	res, err := a.client.Call(ctx, "session.create", params)
	if err != nil {
		res, err = a.client.Call(ctx, "session.create", params)
		if err != nil {
			return "", fmt.Errorf("hermesgw: create session: %w", err)
		}
	}
	var snap struct {
		SessionID string `json:"session_id"`
	}
	if err := json.Unmarshal(res, &snap); err != nil {
		return "", fmt.Errorf("hermesgw: create session: parse: %w", err)
	}
	if snap.SessionID == "" {
		return "", errors.New("hermesgw: create session: no session_id in response")
	}
	return snap.SessionID, nil
}

// Chat implements adapter.Agent. An empty SessionID starts a new session
// (session.create); an existing one is resumed so the gateway publishes
// its events to this connection. The reply streams over message.delta
// events correlated by admission_id.
func (a *Adapter) Chat(ctx context.Context, req adapter.ChatRequest) (adapter.Stream, error) {
	sid := req.SessionID
	if sid == "" {
		var err error
		sid, err = a.CreateSession(ctx, titleOf(req.Text))
		if err != nil {
			return nil, err
		}
	} else {
		if _, err := a.client.Call(ctx, "session.resume", map[string]any{"session_id": sid}); err != nil {
			return nil, fmt.Errorf("hermesgw: resume %s: %w", sid, err)
		}
	}
	sub, err := a.client.Subscribe(ctx, sid)
	if err != nil {
		return nil, err
	}
	streamCtx, cancel := context.WithTimeout(ctx, a.streamTimeout)
	submissionID, err := newSubmissionID()
	if err != nil {
		sub.Close()
		cancel()
		return nil, err
	}
	res, err := a.client.Call(ctx, "prompt.submit", map[string]any{
		"session_id":    sid,
		"submission_id": submissionID,
		"text":          req.Text,
	})
	if err != nil {
		sub.Close()
		cancel()
		return nil, fmt.Errorf("hermesgw: submit: %w", err)
	}
	var receipt struct {
		AdmissionID string `json:"admission_id"`
		Status      string `json:"status"`
	}
	if err := json.Unmarshal(res, &receipt); err != nil {
		sub.Close()
		cancel()
		return nil, fmt.Errorf("hermesgw: submit: parse: %w", err)
	}
	switch receipt.Status {
	case "", "queued":
	default:
		sub.Close()
		cancel()
		return nil, fmt.Errorf("hermesgw: submit: unexpected status %q", receipt.Status)
	}
	if receipt.AdmissionID != "" {
		a.setAdmission(sid, receipt.AdmissionID)
	}
	return &chatStream{
		sub:         sub,
		admissionID: receipt.AdmissionID,
		ctx:         streamCtx,
		cancel:      cancel,
	}, nil
}

// InterruptTask implements adapter.TaskControl (Hearth v1, stage 5).
// Гейтвейский session.interrupt требует точного execution_generation
// (session_authority.py::interrupt: несовпадение → stale_generation), поэтому
// сначала отменяем собственную admission через prompt.cancel — гейтвей внутри
// сам обрабатывает started→interrupt и queued→cancel_queued; при
// stale_generation падаем на receipt (канонический паттерн:
// acp_adapter/gateway_server.py::_cancel_admission).
func (a *Adapter) InterruptTask(ctx context.Context, sessionID string) error {
	admissionID, ok := a.admissionFor(sessionID)
	if !ok {
		// Admission не записана (чат создан до записи или чужой сессии):
		// голый interrupt — гейтвей либо примет, либо честно откажет.
		if _, err := a.client.Call(ctx, "session.interrupt", map[string]any{
			"session_id": sessionID,
		}); err != nil {
			return fmt.Errorf("hermesgw: interrupt %s: %w", sessionID, err)
		}
		return nil
	}
	if _, err := a.client.Call(ctx, "prompt.cancel", map[string]any{
		"session_id": sessionID, "admission_id": admissionID,
	}); err == nil {
		return nil
	} else if !isStaleGeneration(err) {
		return fmt.Errorf("hermesgw: cancel %s: %w", sessionID, err)
	}
	rec, err := a.receipt(ctx, sessionID, admissionID)
	if err != nil {
		return err
	}
	if rec.Status != "started" {
		return nil // Ход завершился между cancel и receipt: останавливать нечего.
	}
	_, err = a.client.Call(ctx, "session.interrupt", map[string]any{
		"session_id":           sessionID,
		"execution_generation": rec.ExecutionGeneration,
	})
	if err == nil {
		return nil
	}
	if !isStaleGeneration(err) {
		return fmt.Errorf("hermesgw: interrupt %s: %w", sessionID, err)
	}
	// Interrupt конфликт с завершением: перечитываем receipt только этой
	// admission, не подменяя текущей генерацией сессии (она может принадлежать
	// уже следующему ходу).
	rec, err = a.receipt(ctx, sessionID, admissionID)
	if err != nil {
		return err
	}
	if rec.Status != "terminal" {
		return fmt.Errorf("hermesgw: interrupt %s: %w", sessionID, err)
	}
	return nil
}

type interruptReceipt struct {
	Status              string `json:"status"`
	ExecutionGeneration int    `json:"execution_generation"`
}

func (a *Adapter) receipt(ctx context.Context, sessionID, admissionID string) (interruptReceipt, error) {
	res, err := a.client.Call(ctx, "prompt.receipt", map[string]any{
		"session_id": sessionID, "admission_id": admissionID,
	})
	if err != nil {
		return interruptReceipt{}, fmt.Errorf("hermesgw: receipt %s: %w", sessionID, err)
	}
	var rec interruptReceipt
	if err := json.Unmarshal(res, &rec); err != nil {
		return interruptReceipt{}, fmt.Errorf("hermesgw: receipt %s: parse: %w", sessionID, err)
	}
	return rec, nil
}

func (a *Adapter) setAdmission(sessionID, admissionID string) {
	a.mu.Lock()
	if a.admissions == nil {
		a.admissions = map[string]string{}
	}
	a.admissions[sessionID] = admissionID
	a.mu.Unlock()
}

func (a *Adapter) admissionFor(sessionID string) (string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	id, ok := a.admissions[sessionID]
	return id, ok
}

// isStaleGeneration — гоночный отказ гейтвея: указанное поколение/ход уже не
// актуальны. Причина приходит в Message (RPCError.Message), код 4001.
func isStaleGeneration(err error) bool {
	var rpcErr *RPCError
	return asRPCError(err, &rpcErr) && rpcErr.Message == "stale_generation"
}

// RespondApproval implements adapter.TaskControl: the gateway RPC
// approval.respond. The gateway demands exactly the four parameter keys
// below (session_controls.respond), the choice must be one the pending
// approval.request offered.
func (a *Adapter) RespondApproval(ctx context.Context, sessionID string, generation int, promptID, choice string) error {
	if _, err := a.client.Call(ctx, "approval.respond", map[string]any{
		"session_id":           sessionID,
		"execution_generation": generation,
		"prompt_id":            promptID,
		"choice":               choice,
	}); err != nil {
		return fmt.Errorf("hermesgw: approval.respond %s/%s: %w", sessionID, promptID, err)
	}
	return nil
}

// RespondClarify implements adapter.TaskControl: the gateway RPC
// clarify.respond. An empty answer is the gateway's documented skip.
func (a *Adapter) RespondClarify(ctx context.Context, sessionID string, generation int, promptID, answer string) error {
	if _, err := a.client.Call(ctx, "clarify.respond", map[string]any{
		"session_id":           sessionID,
		"execution_generation": generation,
		"prompt_id":            promptID,
		"answer":               answer,
	}); err != nil {
		return fmt.Errorf("hermesgw: clarify.respond %s/%s: %w", sessionID, promptID, err)
	}
	return nil
}

// chatStream adapts gateway events to adapter.Stream.
type chatStream struct {
	sub         *Subscription
	admissionID string
	ctx         context.Context
	cancel      context.CancelFunc

	mu       sync.Mutex
	finished bool
}

func (s *chatStream) finish() {
	s.mu.Lock()
	if s.finished {
		s.mu.Unlock()
		return
	}
	s.finished = true
	s.mu.Unlock()
	s.cancel()
	s.sub.Close()
}

// Recv implements adapter.Stream. Terminal signal: io.EOF after Done, per
// the adapter package contract.
func (s *chatStream) Recv() (adapter.Chunk, error) {
	s.mu.Lock()
	finished := s.finished
	s.mu.Unlock()
	if finished {
		return adapter.Chunk{}, io.EOF
	}
	for {
		ev, err := s.sub.Next(s.ctx)
		if err != nil {
			s.finish()
			switch {
			case errors.Is(err, context.Canceled):
				return adapter.Chunk{}, err
			case errors.Is(err, context.DeadlineExceeded):
				return adapter.Chunk{}, fmt.Errorf("hermesgw: turn timed out")
			default:
				return adapter.Chunk{}, err
			}
		}
		if s.admissionID != "" && ev.AdmissionID != "" && ev.AdmissionID != s.admissionID {
			continue // a different turn on the same session
		}
		switch ev.Type {
		case "message.delta":
			var p struct {
				Text *string `json:"text"`
			}
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				continue
			}
			if p.Text == nil {
				continue // segment boundary marker
			}
			return adapter.Chunk{Text: *p.Text}, nil
		case "message.complete":
			var p struct {
				Outcome string `json:"outcome"`
				Status  string `json:"status"`
			}
			_ = json.Unmarshal(ev.Payload, &p)
			s.finish()
			switch p.Outcome {
			case "completed", "interrupted":
				return adapter.Chunk{Done: true}, nil
			case "":
				if p.Status == "complete" {
					return adapter.Chunk{Done: true}, nil
				}
				return adapter.Chunk{}, errors.New("hermesgw: turn ended without outcome")
			default:
				return adapter.Chunk{}, fmt.Errorf("hermesgw: turn outcome %q (status %q)", p.Outcome, p.Status)
			}
		case "session.error":
			var p struct {
				Error   string `json:"error"`
				Message string `json:"message"`
			}
			_ = json.Unmarshal(ev.Payload, &p)
			s.finish()
			msg := p.Error
			if msg == "" {
				msg = p.Message
			}
			if msg == "" {
				msg = "unknown error"
			}
			return adapter.Chunk{}, fmt.Errorf("hermesgw: session error: %s", msg)
		case "approval.request":
			var p struct {
				PromptID            string   `json:"prompt_id"`
				ExecutionGeneration int      `json:"execution_generation"`
				Command             string   `json:"command"`
				Description         string   `json:"description"`
				Choices             []string `json:"choices"`
			}
			_ = json.Unmarshal(ev.Payload, &p)
			return adapter.Chunk{Control: &adapter.ControlEvent{
				Kind:        "approval.request",
				PromptID:    p.PromptID,
				Generation:  p.ExecutionGeneration,
				Command:     p.Command,
				Description: p.Description,
				Choices:     p.Choices,
			}}, nil
		case "clarify.request":
			var p struct {
				PromptID            string   `json:"prompt_id"`
				ExecutionGeneration int      `json:"execution_generation"`
				Question            string   `json:"question"`
				Choices             []string `json:"choices"`
				MultiSelect         bool     `json:"multi_select"`
			}
			_ = json.Unmarshal(ev.Payload, &p)
			return adapter.Chunk{Control: &adapter.ControlEvent{
				Kind:        "clarify.request",
				PromptID:    p.PromptID,
				Generation:  p.ExecutionGeneration,
				Question:    p.Question,
				Choices:     p.Choices,
				MultiSelect: p.MultiSelect,
			}}, nil
		case "approval.settled", "clarify.settled":
			var p struct {
				PromptID            string `json:"prompt_id"`
				ExecutionGeneration int    `json:"execution_generation"`
			}
			_ = json.Unmarshal(ev.Payload, &p)
			return adapter.Chunk{Control: &adapter.ControlEvent{
				Kind:       ev.Type,
				PromptID:   p.PromptID,
				Generation: p.ExecutionGeneration,
			}}, nil
		default:
			// message.start, thinking.delta, agent.step, session.usage,
			// sessions.changed — not chat text; skip.
		}
	}
}

// Close implements adapter.Stream.
func (s *chatStream) Close() error {
	s.finish()
	return nil
}

// transcriptRow is one row of session.transcript.
type transcriptRow struct {
	Role      string  `json:"role"`
	Text      string  `json:"text"`
	Timestamp float64 `json:"timestamp"`
}

type transcriptResult struct {
	Rows []transcriptRow `json:"rows"`
}

// History implements adapter.HistoryAgent: session.transcript, oldest
// first, filtered to user/assistant rows (the phone chat view renders only
// those; tool/system rows would show up mislabeled — noted in the stage
// report). limit > 0 keeps the most recent rows.
func (a *Adapter) History(ctx context.Context, sessionID string, limit int) ([]adapter.Message, error) {
	if sessionID == "" {
		return nil, errors.New("hermesgw: history: empty session id")
	}
	res, err := a.client.Call(ctx, "session.transcript", map[string]any{"session_id": sessionID})
	if err != nil {
		return nil, fmt.Errorf("hermesgw: transcript %s: %w", sessionID, err)
	}
	var tr transcriptResult
	if err := json.Unmarshal(res, &tr); err != nil {
		return nil, fmt.Errorf("hermesgw: transcript %s: parse: %w", sessionID, err)
	}
	out := make([]adapter.Message, 0, len(tr.Rows))
	for _, row := range tr.Rows {
		if row.Role != "user" && row.Role != "assistant" {
			continue
		}
		out = append(out, adapter.Message{
			Role:      row.Role,
			Text:      row.Text,
			CreatedAt: epochToTime(row.Timestamp),
		})
	}
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out, nil
}

// epochToTime converts a gateway epoch-seconds float to time.Time; zero or
// negative values map to the zero time.
func epochToTime(f float64) time.Time {
	if f <= 0 {
		return time.Time{}
	}
	sec := int64(f)
	nsec := int64((f - float64(sec)) * 1e9)
	return time.Unix(sec, nsec)
}

func newSubmissionID() (string, error) { return randHexID("submission id") }

func newRequestID() (string, error) { return randHexID("request id") }

func randHexID(what string) (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("hermesgw: %s: %w", what, err)
	}
	return hex.EncodeToString(buf), nil
}

// titleOf derives a session title from the first user message.
func titleOf(text string) string {
	r := []rune(strings.TrimSpace(text))
	if len(r) > 40 {
		r = r[:40]
	}
	return string(r)
}
