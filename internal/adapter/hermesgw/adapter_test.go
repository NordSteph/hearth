package hermesgw

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/gorilla/websocket"
)

// recorder logs the RPC calls the adapter makes, for assertions.
type recorder struct {
	mu    sync.Mutex
	calls []rpcCall
}

type rpcCall struct {
	Method string
	Params map[string]any
}

func (r *recorder) add(m string, p map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, rpcCall{Method: m, Params: p})
}

func (r *recorder) methods() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.calls))
	for i, c := range r.calls {
		out[i] = c.Method
	}
	return out
}

func (r *recorder) find(method string) (rpcCall, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.calls {
		if c.Method == method {
			return c, true
		}
	}
	return rpcCall{}, false
}

func (r *recorder) count(method string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, c := range r.calls {
		if c.Method == method {
			n++
		}
	}
	return n
}

// gwServer is a configurable fake gateway: a router over one WebSocket
// connection that answers RPCs and can push events after prompt.submit.
type gwServer struct {
	rec        recorder
	mu         sync.Mutex
	responders map[string]func(params map[string]any, ws *websocket.Conn) (any, error)
	// afterSubmit event frames, pushed right after prompt.submit is answered.
	afterSubmit []map[string]any
}

func newGwServer() *gwServer {
	return &gwServer{responders: map[string]func(map[string]any, *websocket.Conn) (any, error){}}
}

func (g *gwServer) responder(method string, fn func(params map[string]any, ws *websocket.Conn) (any, error)) {
	g.mu.Lock()
	g.responders[method] = fn
	g.mu.Unlock()
}

func (g *gwServer) setAfterSubmit(events ...map[string]any) {
	g.mu.Lock()
	g.afterSubmit = events
	g.mu.Unlock()
}

func (g *gwServer) handler(ws *websocket.Conn) {
	defer ws.Close()
	for {
		var frame struct {
			ID     int            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if err := ws.ReadJSON(&frame); err != nil {
			return
		}
		g.rec.add(frame.Method, frame.Params)
		g.mu.Lock()
		fn := g.responders[frame.Method]
		events := g.afterSubmit
		g.mu.Unlock()
		if fn != nil {
			result, rpcErr := fn(frame.Params, ws)
			if rpcErr != nil {
				_ = ws.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": frame.ID, "error": rpcErr})
				continue
			}
			_ = ws.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": frame.ID, "result": result})
		} else {
			_ = ws.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": frame.ID, "result": map[string]any{}})
		}
		if frame.Method == "prompt.submit" {
			for _, ev := range events {
				_ = ws.WriteJSON(map[string]any{"jsonrpc": "2.0", "method": "event", "params": ev})
			}
		}
	}
}

func newTestAdapter(t *testing.T, g *gwServer) *Adapter {
	t.Helper()
	fg := newFakeGateway(t, g.handler)
	a, err := New(Config{Attacher: attacherFor(fg, "tok-gw"), RPCTimeout: 5 * time.Second, StreamTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func deltaEvent(sid, admID, text string) map[string]any {
	return map[string]any{
		"type": "message.delta", "session_id": sid, "admission_id": admID,
		"payload": map[string]any{"text": text},
	}
}

func completeEvent(sid, admID, outcome string) map[string]any {
	return map[string]any{
		"type": "message.complete", "session_id": sid, "admission_id": admID,
		"payload": map[string]any{"outcome": outcome, "status": outcome},
	}
}

// drain reads the stream until Done or error and returns the text.
func drain(t *testing.T, s adapter.Stream) string {
	t.Helper()
	var text string
	for {
		chunk, err := s.Recv()
		if err != nil {
			return text
		}
		text += chunk.Text
		if chunk.Done {
			return text
		}
	}
}

func TestAdapterSessionsMergesScopes(t *testing.T) {
	g := newGwServer()
	g.responder("session.list", func(params map[string]any, ws *websocket.Conn) (any, error) {
		scope, _ := params["scope"].(string)
		if scope == "stored" {
			return map[string]any{
				"scope": "stored",
				"sessions": []any{
					map[string]any{"session_id": "live-1", "title": "Live one", "started_at": 100.0},
					map[string]any{"session_id": "stored-9", "title": "Stored nine", "started_at": 50.0},
				},
			}, nil
		}
		return map[string]any{
			"scope": "live",
			"sessions": []any{
				map[string]any{"session_id": "live-2", "title": "Live two", "started_at": 200.0},
				map[string]any{"session_id": "live-1", "title": "Live one", "started_at": 100.0},
			},
		}, nil
	})
	a := newTestAdapter(t, g)
	sessions, err := a.Sessions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// live-1 appears in both scopes; merged once, newest first.
	if len(sessions) != 3 {
		t.Fatalf("sessions = %d, want 3: %+v", len(sessions), sessions)
	}
	if sessions[0].ID != "live-2" || sessions[0].Title != "Live two" {
		t.Errorf("first = %+v, want live-2", sessions[0])
	}
	if !sessions[0].UpdatedAt.Equal(epochToTime(200)) {
		t.Errorf("UpdatedAt = %v, want %v", sessions[0].UpdatedAt, epochToTime(200))
	}
	ids := []string{sessions[0].ID, sessions[1].ID, sessions[2].ID}
	if ids[1] != "live-1" || ids[2] != "stored-9" {
		t.Errorf("order = %v, want [live-2 live-1 stored-9]", ids)
	}
}

func TestAdapterSessionsStoredFailureTolerated(t *testing.T) {
	g := newGwServer()
	g.responder("session.list", func(params map[string]any, ws *websocket.Conn) (any, error) {
		if scope, _ := params["scope"].(string); scope == "stored" {
			return nil, errors.New("stored scope unavailable")
		}
		return map[string]any{"sessions": []any{
			map[string]any{"session_id": "live-1", "title": "T", "started_at": 1.0},
		}}, nil
	})
	a := newTestAdapter(t, g)
	sessions, err := a.Sessions(context.Background())
	if err != nil {
		t.Fatalf("stored failure must not be fatal: %v", err)
	}
	if len(sessions) != 1 || sessions[0].ID != "live-1" {
		t.Fatalf("sessions = %+v", sessions)
	}
}

func TestAdapterCreateSession(t *testing.T) {
	g := newGwServer()
	g.responder("session.create", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"session_id": "local-abc123", "message_count": 0}, nil
	})
	a := newTestAdapter(t, g)
	sid, err := a.CreateSession(context.Background(), "Привет")
	if err != nil {
		t.Fatal(err)
	}
	if sid != "local-abc123" {
		t.Errorf("sid = %q", sid)
	}
	call, ok := g.rec.find("session.create")
	if !ok {
		t.Fatal("session.create not called")
	}
	// Гейтвей трактует title как identity (resolve_titled_session): с title
	// два чата с одинаковым началом слились бы в одну сессию. Hearth шлёт
	// создание без title; уникальность даёт request_id.
	if _, has := call.Params["title"]; has {
		t.Errorf("title must not be sent (title-as-identity merges chats): %v", call.Params["title"])
	}
	if rid, _ := call.Params["request_id"].(string); rid == "" {
		t.Errorf("request_id must be sent: %v", call.Params)
	}
}

func TestAdapterCreateSessionRetryIdempotent(t *testing.T) {
	g := newGwServer()
	var calls []map[string]any
	g.responder("session.create", func(params map[string]any, ws *websocket.Conn) (any, error) {
		calls = append(calls, params)
		if len(calls) == 1 {
			return nil, &RPCError{Code: -32603, Message: "transient"}
		}
		return map[string]any{"session_id": "local-same"}, nil
	})
	a := newTestAdapter(t, g)
	sid, err := a.CreateSession(context.Background(), "заголовок")
	if err != nil {
		t.Fatalf("retry must succeed: %v", err)
	}
	if sid != "local-same" {
		t.Errorf("sid = %q", sid)
	}
	if len(calls) != 2 {
		t.Fatalf("session.create calls = %d, want 2", len(calls))
	}
	// Повтор идёт с тем же request_id: гейтвей подхватит замороженный
	// запрос (идемпотентность), а не создаст вторую сессию.
	rid0, _ := calls[0]["request_id"].(string)
	rid1, _ := calls[1]["request_id"].(string)
	if rid0 == "" || rid0 != rid1 {
		t.Errorf("retry request_id = %q/%q, want same non-empty", rid0, rid1)
	}
}

func TestAdapterChatNewSessionStreams(t *testing.T) {
	g := newGwServer()
	g.responder("session.create", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"session_id": "local-new1"}, nil
	})
	g.responder("prompt.submit", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"admission_id": "adm-1", "status": "queued"}, nil
	})
	g.setAfterSubmit(
		deltaEvent("local-new1", "adm-1", "Че"),
		deltaEvent("local-new1", "adm-1", "м!"),
		completeEvent("local-new1", "adm-1", "completed"),
	)
	a := newTestAdapter(t, g)
	stream, err := a.Chat(context.Background(), adapter.ChatRequest{Text: "м!"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if got := drain(t, stream); got != "Чем!" {
		t.Errorf("text = %q, want Чем!", got)
	}
	methods := g.rec.methods()
	if len(methods) != 2 || methods[0] != "session.create" || methods[1] != "prompt.submit" {
		t.Errorf("methods = %v, want [session.create prompt.submit] (no resume for a fresh session)", methods)
	}
	sub, ok := g.rec.find("prompt.submit")
	if !ok || sub.Params["session_id"] != "local-new1" {
		t.Errorf("submit params = %+v", sub.Params)
	}
	if s, _ := sub.Params["submission_id"].(string); s == "" {
		t.Error("submission_id empty")
	}
}

func TestAdapterChatExistingSessionResumes(t *testing.T) {
	g := newGwServer()
	g.responder("session.resume", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"session_id": params["session_id"], "messages": []any{}}, nil
	})
	g.responder("prompt.submit", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"admission_id": "adm-9", "status": "queued"}, nil
	})
	g.setAfterSubmit(
		deltaEvent("local-old", "adm-9", "ок"),
		completeEvent("local-old", "adm-9", "completed"),
	)
	a := newTestAdapter(t, g)
	stream, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "local-old", Text: "привет"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if got := drain(t, stream); got != "ок" {
		t.Errorf("text = %q", got)
	}
	resume, ok := g.rec.find("session.resume")
	if !ok {
		t.Fatal("session.resume not called for an existing session")
	}
	if resume.Params["session_id"] != "local-old" {
		t.Errorf("resume params = %+v", resume.Params)
	}
}

// TestAdapterChatCloseDoesNotNotifyGateway — v1 этап 4 «Устойчивость»:
// отключение клиента (блокировка телефона) не должно останавливать задачу
// агента. Закрытие чат-стрима — чисто локальная операция: gateway не
// получает ни одного cancel/interrupt-RPC, уже принятый prompt.submit
// продолжает выполняться на стороне Hermes, а результат после
// переподключения виден через session.transcript.
func TestAdapterChatCloseDoesNotNotifyGateway(t *testing.T) {
	g := newGwServer()
	g.responder("session.create", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"session_id": "local-long"}, nil
	})
	g.responder("prompt.submit", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"admission_id": "adm-L", "status": "queued"}, nil
	})
	// Задача ещё исполняется: gateway отдал дельты, но complete не присылал.
	g.setAfterSubmit(
		deltaEvent("local-long", "adm-L", "часть1 "),
		deltaEvent("local-long", "adm-L", "часть2"),
	)
	a := newTestAdapter(t, g)
	stream, err := a.Chat(context.Background(), adapter.ChatRequest{Text: "очень долгая задача"})
	if err != nil {
		t.Fatal(err)
	}
	// Клиент прочитал первую дельту и «телефон отключился»: стрим закрыт.
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	// После закрытия Recv возвращает io.EOF — стрим завершён.
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("Recv после Close = %v, want io.EOF", err)
	}
	// Gateway получил только session.create и prompt.submit: никаких
	// cancel/interrupt/stop-RPC — задача на стороне агента не прервана.
	methods := g.rec.methods()
	if len(methods) != 2 || methods[0] != "session.create" || methods[1] != "prompt.submit" {
		t.Errorf("RPC gateway после закрытия стрима = %v, want [session.create prompt.submit]", methods)
	}
}

func TestAdapterChatSkipsForeignAdmission(t *testing.T) {
	g := newGwServer()
	g.responder("session.resume", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"session_id": params["session_id"]}, nil
	})
	g.responder("prompt.submit", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"admission_id": "adm-mine", "status": "queued"}, nil
	})
	g.setAfterSubmit(
		deltaEvent("local-x", "adm-other", "чужое"),
		deltaEvent("local-x", "adm-mine", "моё"),
		completeEvent("local-x", "adm-mine", "completed"),
	)
	a := newTestAdapter(t, g)
	stream, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "local-x", Text: "т"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if got := drain(t, stream); got != "моё" {
		t.Errorf("text = %q, want моё (foreign admission must be skipped)", got)
	}
}

func TestAdapterChatInterruptedIsDone(t *testing.T) {
	g := newGwServer()
	g.responder("session.resume", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"session_id": params["session_id"]}, nil
	})
	g.responder("prompt.submit", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"admission_id": "adm-i", "status": "queued"}, nil
	})
	g.setAfterSubmit(
		deltaEvent("local-i", "adm-i", "частично"),
		completeEvent("local-i", "adm-i", "interrupted"),
	)
	a := newTestAdapter(t, g)
	stream, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "local-i", Text: "д"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if got := drain(t, stream); got != "частично" {
		t.Errorf("text = %q", got)
	}
}

func TestAdapterChatFailedOutcomeErrors(t *testing.T) {
	g := newGwServer()
	g.responder("session.resume", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"session_id": params["session_id"]}, nil
	})
	g.responder("prompt.submit", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"admission_id": "adm-e", "status": "queued"}, nil
	})
	g.setAfterSubmit(completeEvent("local-e", "adm-e", "error"))
	a := newTestAdapter(t, g)
	stream, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "local-e", Text: "п"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if _, err := stream.Recv(); err == nil {
		t.Fatal("want error for failed outcome, got nil")
	}
}

func TestAdapterHistoryFiltersRolesAndLimits(t *testing.T) {
	g := newGwServer()
	g.responder("session.transcript", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{
			"session_id": "local-h",
			"rows": []any{
				map[string]any{"role": "user", "text": "вопрос1", "timestamp": 10.0, "row_kind": "message"},
				map[string]any{"role": "assistant", "text": "ответ1", "timestamp": 11.0, "row_kind": "message"},
				map[string]any{"role": "tool", "text": "tool output", "timestamp": 12.0, "row_kind": "tool_call"},
				map[string]any{"role": "user", "text": "вопрос2", "timestamp": 13.0, "row_kind": "message"},
			},
		}, nil
	})
	a := newTestAdapter(t, g)
	msgs, err := a.History(context.Background(), "local-h", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 {
		t.Fatalf("msgs = %d, want 2: %+v", len(msgs), msgs)
	}
	if msgs[0].Role != "assistant" || msgs[0].Text != "ответ1" {
		t.Errorf("msgs[0] = %+v", msgs[0])
	}
	if msgs[1].Role != "user" || msgs[1].Text != "вопрос2" {
		t.Errorf("msgs[1] = %+v", msgs[1])
	}
	if !msgs[1].CreatedAt.Equal(epochToTime(13)) {
		t.Errorf("CreatedAt = %v, want %v", msgs[1].CreatedAt, epochToTime(13))
	}
}

func TestAdapterStatus(t *testing.T) {
	g := newGwServer()
	g.responder("ping", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"pong": true}, nil
	})
	a := newTestAdapter(t, g)
	status, err := a.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if status != "online" {
		t.Errorf("status = %q, want online", status)
	}
}

func TestAdapterChatStreamForwardsControlEvents(t *testing.T) {
	g := newGwServer()
	g.responder("session.create", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"session_id": "local-ctl"}, nil
	})
	g.responder("prompt.submit", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"admission_id": "adm-ctl", "status": "queued"}, nil
	})
	g.setAfterSubmit(
		map[string]any{"type": "approval.request", "session_id": "local-ctl", "admission_id": "adm-ctl",
			"payload": map[string]any{"kind": "approval", "prompt_id": "p-1", "execution_generation": 3,
				"command": "rm file.txt", "description": "удалить файл", "choices": []any{"once", "deny"}}},
		map[string]any{"type": "clarify.request", "session_id": "local-ctl", "admission_id": "adm-ctl",
			"payload": map[string]any{"kind": "clarify", "prompt_id": "c-1", "execution_generation": 3,
				"question": "Какой вариант?", "choices": []any{"A", "B"}, "multi_select": false}},
		map[string]any{"type": "approval.settled", "session_id": "local-ctl", "admission_id": "adm-ctl",
			"payload": map[string]any{"prompt_id": "p-1", "execution_generation": 3}},
		map[string]any{"type": "clarify.settled", "session_id": "local-ctl", "admission_id": "adm-ctl",
			"payload": map[string]any{"prompt_id": "c-1", "execution_generation": 3}},
		deltaEvent("local-ctl", "adm-ctl", "готово"),
		completeEvent("local-ctl", "adm-ctl", "completed"),
	)
	a := newTestAdapter(t, g)
	stream, err := a.Chat(context.Background(), adapter.ChatRequest{Text: "сделай"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	chunk, err := stream.Recv()
	if err != nil {
		t.Fatalf("approval.request: %v", err)
	}
	ce := chunk.Control
	if ce == nil || ce.Kind != "approval.request" {
		t.Fatalf("first chunk = %+v, want approval.request control", chunk)
	}
	if ce.PromptID != "p-1" || ce.Generation != 3 || ce.Command != "rm file.txt" ||
		ce.Description != "удалить файл" || len(ce.Choices) != 2 || ce.Choices[0] != "once" || ce.Choices[1] != "deny" {
		t.Errorf("control = %+v", ce)
	}

	chunk, err = stream.Recv()
	if err != nil {
		t.Fatalf("clarify.request: %v", err)
	}
	ce = chunk.Control
	if ce == nil || ce.Kind != "clarify.request" || ce.PromptID != "c-1" || ce.Question != "Какой вариант?" ||
		len(ce.Choices) != 2 || ce.MultiSelect {
		t.Errorf("clarify control = %+v", ce)
	}

	chunk, err = stream.Recv()
	if err != nil {
		t.Fatalf("approval.settled: %v", err)
	}
	if chunk.Control == nil || chunk.Control.Kind != "approval.settled" || chunk.Control.PromptID != "p-1" {
		t.Errorf("settled = %+v", chunk.Control)
	}

	chunk, err = stream.Recv()
	if err != nil {
		t.Fatalf("clarify.settled: %v", err)
	}
	if chunk.Control == nil || chunk.Control.Kind != "clarify.settled" || chunk.Control.PromptID != "c-1" {
		t.Errorf("settled = %+v", chunk.Control)
	}

	if got := drain(t, stream); got != "готово" {
		t.Errorf("text after controls = %q, want готово", got)
	}
}

func TestAdapterTaskControlRPCs(t *testing.T) {
	g := newGwServer()
	a := newTestAdapter(t, g)

	if err := a.InterruptTask(context.Background(), "local-x"); err != nil {
		t.Fatal(err)
	}
	call, ok := g.rec.find("session.interrupt")
	if !ok {
		t.Fatal("session.interrupt not called")
	}
	if call.Params["session_id"] != "local-x" {
		t.Errorf("interrupt params = %v", call.Params)
	}

	if err := a.RespondApproval(context.Background(), "local-x", 7, "p-9", "once"); err != nil {
		t.Fatal(err)
	}
	call, _ = g.rec.find("approval.respond")
	if len(call.Params) != 4 || call.Params["session_id"] != "local-x" ||
		call.Params["execution_generation"] != float64(7) ||
		call.Params["prompt_id"] != "p-9" || call.Params["choice"] != "once" {
		t.Errorf("approval.respond params = %v (gateway demands exactly these 4 keys)", call.Params)
	}

	if err := a.RespondClarify(context.Background(), "local-x", 8, "c-9", " ответ"); err != nil {
		t.Fatal(err)
	}
	call, _ = g.rec.find("clarify.respond")
	if len(call.Params) != 4 || call.Params["answer"] != " ответ" ||
		call.Params["execution_generation"] != float64(8) {
		t.Errorf("clarify.respond params = %v", call.Params)
	}
}

// Три теста ниже описывают канонический паттерн остановки у гейтвея
// (acp_adapter/gateway_server.py::_cancel_admission): session.interrupt
// требует точного execution_generation (session_authority.py: несовпадение →
// stale_generation), поэтому адаптер сначала отменяет собственную admission
// через prompt.cancel (гейтвей внутри сам обрабатывает started→interrupt и
// queued→cancel_queued), а при stale_generation падает на prompt.receipt.

// TestAdapterInterruptTaskCancelsOwnAdmission: если admission известна,
// остановка идёт через prompt.cancel, session.interrupt не вызывается.
func TestAdapterInterruptTaskCancelsOwnAdmission(t *testing.T) {
	g := newGwServer()
	g.responder("prompt.submit", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"admission_id": "adm-1", "status": "queued"}, nil
	})
	g.responder("prompt.cancel", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"status": "terminal"}, nil
	})
	a := newTestAdapter(t, g)

	if _, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "local-adm-1", Text: "sleep 90"}); err != nil {
		t.Fatalf("chat: %v", err)
	}
	if err := a.InterruptTask(context.Background(), "local-adm-1"); err != nil {
		t.Fatalf("InterruptTask: %v", err)
	}
	call, ok := g.rec.find("prompt.cancel")
	if !ok {
		t.Fatal("prompt.cancel не вызван: адаптер обязан отменять собственную admission")
	}
	if call.Params["session_id"] != "local-adm-1" || call.Params["admission_id"] != "adm-1" {
		t.Errorf("prompt.cancel params = %v", call.Params)
	}
	if _, bad := g.rec.find("session.interrupt"); bad {
		t.Error("session.interrupt не должен вызываться, когда prompt.cancel успех")
	}
}

// TestAdapterInterruptTaskStaleCancelThenReceiptInterrupt: cancel отбивается
// stale_generation, receipt показывает status=started — interrupt вызывается
// с точным execution_generation из receipt (его требует гейтвей).
func TestAdapterInterruptTaskStaleCancelThenReceiptInterrupt(t *testing.T) {
	g := newGwServer()
	g.responder("prompt.submit", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"admission_id": "adm-2", "status": "queued"}, nil
	})
	g.responder("prompt.cancel", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return nil, &RPCError{Code: 4001, Message: "stale_generation"}
	})
	g.responder("prompt.receipt", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"status": "started", "execution_generation": 7}, nil
	})
	a := newTestAdapter(t, g)

	if _, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "local-adm-2", Text: "sleep 90"}); err != nil {
		t.Fatalf("chat: %v", err)
	}
	if err := a.InterruptTask(context.Background(), "local-adm-2"); err != nil {
		t.Fatalf("InterruptTask: %v", err)
	}
	rec, ok := g.rec.find("prompt.receipt")
	if !ok {
		t.Fatal("prompt.receipt не вызван после stale cancel")
	}
	if rec.Params["session_id"] != "local-adm-2" || rec.Params["admission_id"] != "adm-2" {
		t.Errorf("prompt.receipt params = %v", rec.Params)
	}
	call, ok := g.rec.find("session.interrupt")
	if !ok {
		t.Fatal("session.interrupt не вызван после stale cancel и started receipt")
	}
	if call.Params["session_id"] != "local-adm-2" || call.Params["execution_generation"] != float64(7) {
		t.Errorf("session.interrupt params = %v (гейтвей требует точный execution_generation)", call.Params)
	}
}

// TestAdapterInterruptTaskSettledInBetween: cancel отбивается stale_generation,
// но receipt показывает, что ход уже не исполняется — останавливать нечего,
// InterruptTask завершается чисто, session.interrupt не вызывается.
func TestAdapterInterruptTaskSettledInBetween(t *testing.T) {
	g := newGwServer()
	g.responder("prompt.submit", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"admission_id": "adm-3", "status": "queued"}, nil
	})
	g.responder("prompt.cancel", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return nil, &RPCError{Code: 4001, Message: "stale_generation"}
	})
	g.responder("prompt.receipt", func(params map[string]any, ws *websocket.Conn) (any, error) {
		return map[string]any{"status": "terminal"}, nil
	})
	a := newTestAdapter(t, g)

	if _, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "local-adm-3", Text: "sleep 90"}); err != nil {
		t.Fatalf("chat: %v", err)
	}
	if err := a.InterruptTask(context.Background(), "local-adm-3"); err != nil {
		t.Fatalf("InterruptTask: %v", err)
	}
	if _, bad := g.rec.find("session.interrupt"); bad {
		t.Error("session.interrupt не должен вызываться, когда ход уже завершился")
	}
}

var _ adapter.Agent = (*Adapter)(nil)
var _ adapter.SessionCreator = (*Adapter)(nil)
var _ adapter.HistoryAgent = (*Adapter)(nil)
var _ adapter.TaskControl = (*Adapter)(nil)
