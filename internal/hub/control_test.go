package hub

import (
	"context"
	"io"
	"sync"
	"testing"

	"github.com/gorilla/websocket"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/NordSteph/hearth/internal/store"
)

// --- Hearth v1, этап 5: управление задачей (стоп, подтверждения, уточнения) ---

// controlAgent имитирует hermesgw: реализует adapter.Agent и
// adapter.TaskControl, а также проигрывает заранее заданный сценарий
// чанков (control-события, текст, Done).
type controlAgent struct {
	mu           sync.Mutex
	script       []adapter.Chunk
	interrupts   []string
	approvalArgs []controlCall
	clarifyArgs  []controlCall
	interruptErr error
	respondErr   error
}

type controlCall struct {
	sessionID  string
	generation int
	promptID   string
	value      string // choice (approval) или answer (clarify)
}

func (a *controlAgent) ID() string   { return "control" }
func (a *controlAgent) Name() string { return "Control Agent" }

func (a *controlAgent) Status(context.Context) (string, error) { return "online", nil }

func (a *controlAgent) Sessions(context.Context) ([]adapter.SessionInfo, error) {
	return []adapter.SessionInfo{{ID: "cs-1", Title: "control"}}, nil
}

func (a *controlAgent) Chat(_ context.Context, _ adapter.ChatRequest) (adapter.Stream, error) {
	a.mu.Lock()
	script := a.script
	a.script = nil // сценарий одноразовый
	a.mu.Unlock()
	return &scriptStream{chunks: script}, nil
}

func (a *controlAgent) InterruptTask(_ context.Context, sessionID string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.interrupts = append(a.interrupts, sessionID)
	return a.interruptErr
}

func (a *controlAgent) RespondApproval(_ context.Context, sessionID string, generation int, promptID, choice string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.approvalArgs = append(a.approvalArgs, controlCall{sessionID, generation, promptID, choice})
	return a.respondErr
}

func (a *controlAgent) RespondClarify(_ context.Context, sessionID string, generation int, promptID, answer string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.clarifyArgs = append(a.clarifyArgs, controlCall{sessionID, generation, promptID, answer})
	return a.respondErr
}

// scriptStream отдаёт чанки по очереди, затем io.EOF.
type scriptStream struct {
	chunks []adapter.Chunk
	i      int
}

func (s *scriptStream) Recv() (adapter.Chunk, error) {
	if s.i >= len(s.chunks) {
		return adapter.Chunk{}, io.EOF
	}
	ch := s.chunks[s.i]
	s.i++
	return ch, nil
}

func (s *scriptStream) Close() error { return nil }

// newControlEnv поднимает хаб с controlAgent вместо дефолтного агента.
func newControlEnv(t *testing.T, script []adapter.Chunk) (*testEnv, *controlAgent) {
	t.Helper()
	env := newTestEnv(t)
	ag := &controlAgent{script: script}
	env.hub.cfg.Registry.Register(ag)
	return env, ag
}

// controlClient авторизует новое соединение как owner.
func controlClient(t *testing.T, env *testEnv) *websocket.Conn {
	t.Helper()
	code, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, env)
	token, _, _ := pairDevice(t, c, code, "laptop")
	authDevice(t, c, token)
	return c
}

func intField(t *testing.T, m map[string]any, key string) int {
	t.Helper()
	v, ok := m[key].(float64)
	if !ok {
		t.Fatalf("field %q = %v, want number", key, m[key])
	}
	return int(v)
}

func strList(t *testing.T, m map[string]any, key string) []string {
	t.Helper()
	raw, ok := m[key].([]any)
	if !ok {
		t.Fatalf("field %q = %v, want array", key, m[key])
	}
	out := make([]string, 0, len(raw))
	for _, v := range raw {
		s, _ := v.(string)
		out = append(out, s)
	}
	return out
}

// TestHubStream_ForwardsControlEvents: control-события потока адаптера
// доставляются клиенту как отдельные сообщения (без req_id) в исходном
// порядке, текст и chat.done — без изменений.
func TestHubStream_ForwardsControlEvents(t *testing.T) {
	script := []adapter.Chunk{
		{Control: &adapter.ControlEvent{Kind: "approval.request", PromptID: "p-1", Generation: 3,
			Command: "rm file.txt", Description: "удалить файл", Choices: []string{"once", "deny"}}},
		{Control: &adapter.ControlEvent{Kind: "clarify.request", PromptID: "c-1", Generation: 3,
			Question: "Какой вариант?", Choices: []string{"A", "B"}, MultiSelect: true}},
		{Text: "мыслю"},
		{Control: &adapter.ControlEvent{Kind: "approval.settled", PromptID: "p-1", Generation: 3}},
		{Control: &adapter.ControlEvent{Kind: "clarify.settled", PromptID: "c-1", Generation: 3}},
		{Text: "готово", Done: true},
	}
	env, _ := newControlEnv(t, script)
	c := controlClient(t, env)

	sendMsg(t, c, map[string]any{"type": "chat.send", "req_id": "k0", "agent": "control", "session_id": "cs-1", "text": "сделай"})

	m := readMsg(t, c)
	if m["type"] != "approval.request" {
		t.Fatalf("1st message = %v, want approval.request", m)
	}
	assertKeys(t, m, "session_id", "prompt_id", "execution_generation", "command", "description", "choices")
	if m["session_id"] != "cs-1" || m["prompt_id"] != "p-1" ||
		strField(t, m, "command") != "rm file.txt" || strField(t, m, "description") != "удалить файл" {
		t.Errorf("approval.request = %v", m)
	}
	if intField(t, m, "execution_generation") != 3 {
		t.Errorf("generation = %v", m["execution_generation"])
	}
	if got := strList(t, m, "choices"); len(got) != 2 || got[0] != "once" || got[1] != "deny" {
		t.Errorf("choices = %v", got)
	}

	m = readMsg(t, c)
	if m["type"] != "clarify.request" {
		t.Fatalf("2nd message = %v, want clarify.request", m)
	}
	assertKeys(t, m, "session_id", "prompt_id", "execution_generation", "question", "choices", "multi_select")
	if m["prompt_id"] != "c-1" || strField(t, m, "question") != "Какой вариант?" {
		t.Errorf("clarify.request = %v", m)
	}
	if m["multi_select"] != true {
		t.Errorf("multi_select = %v", m["multi_select"])
	}
	if got := strList(t, m, "choices"); len(got) != 2 || got[0] != "A" || got[1] != "B" {
		t.Errorf("choices = %v", got)
	}

	m = readMsg(t, c)
	if m["type"] != "chat.delta" || strField(t, m, "text") != "мыслю" {
		t.Fatalf("3rd message = %v, want chat.delta мыслю", m)
	}

	m = readMsg(t, c)
	if m["type"] != "approval.settled" || m["session_id"] != "cs-1" || m["prompt_id"] != "p-1" {
		t.Fatalf("4th message = %v, want approval.settled p-1", m)
	}

	m = readMsg(t, c)
	if m["type"] != "clarify.settled" || m["prompt_id"] != "c-1" {
		t.Fatalf("5th message = %v, want clarify.settled c-1", m)
	}

	m = readMsg(t, c)
	if m["type"] != "chat.delta" || strField(t, m, "text") != "готово" {
		t.Fatalf("6th message = %v, want chat.delta готово", m)
	}
	m = readMsg(t, c)
	if m["type"] != "chat.done" || m["req_id"] != "k0" || m["session_id"] != "cs-1" {
		t.Fatalf("7th message = %v, want chat.done", m)
	}
}

// TestHubTaskStop: task.stop зовёт InterruptTask и отвечает task.ok;
// ошибки — неизвестный агент, агент без TaskControl, сбой агента —
// отвечают task.err.
func TestHubTaskStop(t *testing.T) {
	env, ag := newControlEnv(t, nil)
	c := controlClient(t, env)

	sendMsg(t, c, map[string]any{"type": "task.stop", "req_id": "s1", "agent": "control", "session_id": "cs-1"})
	m := readMsg(t, c)
	if m["type"] != "task.ok" || m["req_id"] != "s1" || m["session_id"] != "cs-1" {
		t.Fatalf("task.stop reply = %v, want task.ok", m)
	}
	ag.mu.Lock()
	interrupts := append([]string(nil), ag.interrupts...)
	ag.mu.Unlock()
	if len(interrupts) != 1 || interrupts[0] != "cs-1" {
		t.Fatalf("interrupts = %v, want [cs-1]", interrupts)
	}

	// Неизвестный агент → task.err.
	sendMsg(t, c, map[string]any{"type": "task.stop", "req_id": "s2", "agent": "ghost", "session_id": "cs-1"})
	m = readMsg(t, c)
	if m["type"] != "task.err" || m["req_id"] != "s2" {
		t.Fatalf("unknown agent reply = %v, want task.err", m)
	}

	// Агент без TaskControl (mock) → task.err.
	sendMsg(t, c, map[string]any{"type": "task.stop", "req_id": "s3", "agent": "mock", "session_id": "sess-1"})
	m = readMsg(t, c)
	if m["type"] != "task.err" || m["req_id"] != "s3" {
		t.Fatalf("non-control agent reply = %v, want task.err", m)
	}

	// Сбой агента → task.err с текстом ошибки.
	ag.mu.Lock()
	ag.interruptErr = context.DeadlineExceeded
	ag.mu.Unlock()
	sendMsg(t, c, map[string]any{"type": "task.stop", "req_id": "s4", "agent": "control", "session_id": "cs-1"})
	m = readMsg(t, c)
	if m["type"] != "task.err" || m["req_id"] != "s4" || strField(t, m, "error") == "" {
		t.Fatalf("agent error reply = %v, want task.err with error text", m)
	}
}

// TestHubApprovalRespond: approval.respond зовёт RespondApproval с точными
// параметрами и отвечает prompt.ok; сбой агента — prompt.err.
func TestHubApprovalRespond(t *testing.T) {
	env, ag := newControlEnv(t, nil)
	c := controlClient(t, env)

	sendMsg(t, c, map[string]any{
		"type": "approval.respond", "req_id": "a1", "agent": "control", "session_id": "cs-1",
		"prompt_id": "p-1", "execution_generation": 3, "choice": "once",
	})
	m := readMsg(t, c)
	if m["type"] != "prompt.ok" || m["req_id"] != "a1" || m["session_id"] != "cs-1" || m["prompt_id"] != "p-1" {
		t.Fatalf("approval.respond reply = %v, want prompt.ok", m)
	}
	ag.mu.Lock()
	args := append([]controlCall(nil), ag.approvalArgs...)
	ag.mu.Unlock()
	if len(args) != 1 || args[0] != (controlCall{"cs-1", 3, "p-1", "once"}) {
		t.Fatalf("approval args = %v, want [{cs-1 3 p-1 once}]", args)
	}

	// Сбой агента → prompt.err.
	ag.mu.Lock()
	ag.respondErr = context.DeadlineExceeded
	ag.mu.Unlock()
	sendMsg(t, c, map[string]any{
		"type": "approval.respond", "req_id": "a2", "agent": "control", "session_id": "cs-1",
		"prompt_id": "p-2", "execution_generation": 3, "choice": "deny",
	})
	m = readMsg(t, c)
	if m["type"] != "prompt.err" || m["req_id"] != "a2" || strField(t, m, "error") == "" {
		t.Fatalf("error reply = %v, want prompt.err with error text", m)
	}
}

// TestHubClarifyRespond: clarify.respond зовёт RespondClarify и отвечает
// prompt.ok; пустой ответ — легальный «пропуск» и тоже prompt.ok.
func TestHubClarifyRespond(t *testing.T) {
	env, ag := newControlEnv(t, nil)
	c := controlClient(t, env)

	sendMsg(t, c, map[string]any{
		"type": "clarify.respond", "req_id": "q1", "agent": "control", "session_id": "cs-1",
		"prompt_id": "c-1", "execution_generation": 5, "answer": "вариант B",
	})
	m := readMsg(t, c)
	if m["type"] != "prompt.ok" || m["req_id"] != "q1" || m["session_id"] != "cs-1" || m["prompt_id"] != "c-1" {
		t.Fatalf("clarify.respond reply = %v, want prompt.ok", m)
	}
	ag.mu.Lock()
	args := append([]controlCall(nil), ag.clarifyArgs...)
	ag.mu.Unlock()
	if len(args) != 1 || args[0] != (controlCall{"cs-1", 5, "c-1", "вариант B"}) {
		t.Fatalf("clarify args = %v, want [{cs-1 5 c-1 вариант B}]", args)
	}

	// Пустой ответ (пропуск) — тоже prompt.ok.
	sendMsg(t, c, map[string]any{
		"type": "clarify.respond", "req_id": "q2", "agent": "control", "session_id": "cs-1",
		"prompt_id": "c-2", "execution_generation": 5, "answer": "",
	})
	m = readMsg(t, c)
	if m["type"] != "prompt.ok" || m["req_id"] != "q2" {
		t.Fatalf("empty answer reply = %v, want prompt.ok", m)
	}
}
