package hermes_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/NordSteph/hearth/internal/adapter/hermes"
)

const (
	testToken  = "test-her…m-123"
	testKeyEnv = "HEARTH_HERMES_TEST_API_KEY"
)

// Compile-time asserts: Adapter обязан реализовать оба интерфейса.
var (
	_ adapter.Agent        = (*hermes.Adapter)(nil)
	_ hermes.SkillProvider = (*hermes.Adapter)(nil)
)

// newTestAdapter создаёт Adapter, направленный на сервер srv, с тестовым
// токеном в ENV (t.Setenv восстановит окружение после теста).
func newTestAdapter(t *testing.T, srvURL string) *hermes.Adapter {
	t.Helper()
	t.Setenv(testKeyEnv, testToken)
	a, err := hermes.New(hermes.Config{
		BaseURL:   srvURL,
		APIKeyEnv: testKeyEnv,
		AgentID:   "hermes-test",
		AgentName: "Hermes Test",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

// sseEvent форматирует одно SSE-событие; пустой event => только data-строка
// (тип лежит внутри JSON — проверка толерантности парсера).
func sseEvent(event, data string) string {
	if event != "" {
		return "event: " + event + "\ndata: " + data + "\n\n"
	}
	return "data: " + data + "\n\n"
}

// --- Сценарий 1: Status ---

func TestStatus(t *testing.T) {
	cases := []struct {
		name string
		code int
		want string
	}{
		{"200_online", http.StatusOK, "online"},
		{"500_offline", http.StatusInternalServerError, "offline"},
		{"401_auth_error", http.StatusUnauthorized, "auth_error"},
		{"403_auth_error", http.StatusForbidden, "auth_error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/health" {
					t.Errorf("health request path = %q, want /health", r.URL.Path)
				}
				w.WriteHeader(tc.code)
			}))
			defer srv.Close()

			a := newTestAdapter(t, srv.URL)
			st, err := a.Status(context.Background())
			if err != nil {
				t.Fatalf("Status: unexpected error: %v", err)
			}
			if st != tc.want {
				t.Errorf("Status = %q, want %q", st, tc.want)
			}
		})
	}

	t.Run("closed_server_offline", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		url := srv.URL
		srv.Close()

		a := newTestAdapter(t, url)
		st, _ := a.Status(context.Background())
		if st != "offline" {
			t.Errorf("Status with closed server = %q, want offline", st)
		}
	})
}

// --- Сценарий 2: New (валидация конфига и ENV) ---

func TestNewValidation(t *testing.T) {
	t.Setenv(testKeyEnv, testToken)

	if _, err := hermes.New(hermes.Config{BaseURL: "http://127.0.0.1:8642"}); err == nil {
		t.Error("empty APIKeyEnv: want error, got nil")
	}
	if _, err := hermes.New(hermes.Config{BaseURL: "http://127.0.0.1:8642", APIKeyEnv: "HEARTH_HERMES_DEFINITELY_ABSENT_KEY"}); err == nil {
		t.Error("missing env key: want error, got nil")
	}
	if _, err := hermes.New(hermes.Config{APIKeyEnv: testKeyEnv}); err == nil {
		t.Error("empty BaseURL: want error, got nil")
	}
}

// Токен читается из ENV при каждом запросе: если ключ исчез после New —
// Status => auth_error, Chat/Sessions => ошибка, без паники.
func TestTokenMissingAtRuntime(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	a := newTestAdapter(t, srv.URL)

	os.Unsetenv(testKeyEnv)

	if st, err := a.Status(context.Background()); st != "auth_error" || err != nil {
		t.Errorf("Status without token = (%q, %v), want (auth_error, nil)", st, err)
	}
	if _, err := a.Chat(context.Background(), adapter.ChatRequest{Text: "привет"}); err == nil {
		t.Error("Chat without token: want error, got nil")
	}
	if _, err := a.Sessions(context.Background()); err == nil {
		t.Error("Sessions without token: want error, got nil")
	}
}

// --- Сценарий 3: Sessions (толерантный парсер массив/objects) ---

func TestSessions(t *testing.T) {
	t.Run("json_array", func(t *testing.T) {
		body := `[
			{"id":"a","title":"Первая","updated_at":"2026-12-14T10:00:00Z"},
			{"id":"b","title":"Вторая"}
		]`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/sessions" {
				t.Errorf("path = %q, want /api/sessions", r.URL.Path)
			}
			if got := r.URL.Query().Get("limit"); got != "100" {
				t.Errorf("limit query = %q, want 100", got)
			}
			fmt.Fprint(w, body)
		}))
		defer srv.Close()

		a := newTestAdapter(t, srv.URL)
		got, err := a.Sessions(context.Background())
		if err != nil {
			t.Fatalf("Sessions: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("len = %d, want 2", len(got))
		}
		if got[0].ID != "a" || got[0].Title != "Первая" {
			t.Errorf("session[0] = %+v", got[0])
		}
		wantTime := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
		if !got[0].UpdatedAt.Equal(wantTime) {
			t.Errorf("session[0].UpdatedAt = %v, want %v", got[0].UpdatedAt, wantTime)
		}
		if got[1].ID != "b" || !got[1].UpdatedAt.IsZero() {
			t.Errorf("session[1] = %+v, want id b and zero UpdatedAt", got[1])
		}
	})

	t.Run("object_with_items", func(t *testing.T) {
		body := `{"items":[{"id":"c","title":"Третья","updated_at":"2026-12-14T11:00:00Z"},{"id":"d","title":"Четвёртая"}]}`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, body)
		}))
		defer srv.Close()

		a := newTestAdapter(t, srv.URL)
		got, err := a.Sessions(context.Background())
		if err != nil {
			t.Fatalf("Sessions: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("len = %d, want 2", len(got))
		}
		if got[0].ID != "c" || got[0].Title != "Третья" {
			t.Errorf("session[0] = %+v", got[0])
		}
		if got[1].ID != "d" || !got[1].UpdatedAt.IsZero() {
			t.Errorf("session[1] = %+v, want id d and zero UpdatedAt", got[1])
		}
	})
}

// --- Сценарий 4: Chat happy path ---

func TestChatHappyPath(t *testing.T) {
	t.Run("event_lines", func(t *testing.T) {
		sse := sseEvent("assistant.delta", `{"text":"Привет"}`) +
			sseEvent("assistant.delta", `{"delta":"!"}`) +
			sseEvent("tool.started", `{"tool":"bash"}`) +
			sseEvent("run.completed", `{"status":"completed"}`)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if got := r.Header.Get("Authorization"); got != "Bearer "+testToken {
				t.Errorf("Authorization = %q, want Bearer <token>", got)
			}
			if r.URL.Path != "/api/sessions/sess-1/chat/stream" {
				t.Errorf("path = %q, want /api/sessions/sess-1/chat/stream", r.URL.Path)
			}
			var body map[string]string
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode request body: %v", err)
			} else if body["input"] != "go" {
				t.Errorf("input = %q, want go", body["input"])
			}
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, sse)
		}))
		defer srv.Close()

		a := newTestAdapter(t, srv.URL)
		st, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "sess-1", Text: "go"})
		if err != nil {
			t.Fatalf("Chat: %v", err)
		}
		defer st.Close()

		c1, err := st.Recv()
		if err != nil {
			t.Fatalf("first Recv: %v", err)
		}
		if c1.Text != "Привет" {
			t.Errorf("first chunk text = %q, want Привет", c1.Text)
		}
		c2, err := st.Recv()
		if err != nil {
			t.Fatalf("second Recv: %v", err)
		}
		if c2.Text != "!" {
			t.Errorf("second chunk text = %q, want !", c2.Text)
		}
		if _, err := st.Recv(); !errors.Is(err, io.EOF) {
			t.Errorf("third Recv = %v, want io.EOF (tool.* events must be ignored)", err)
		}
	})

	t.Run("type_inside_data", func(t *testing.T) {
		sse := sseEvent("", `{"type":"assistant.delta","text":"раз"}`) +
			sseEvent("", `{"type":"tool.completed","tool":"x"}`) +
			sseEvent("", `{"type":"run.completed"}`)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, sse)
		}))
		defer srv.Close()

		a := newTestAdapter(t, srv.URL)
		st, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "sess-1", Text: "go"})
		if err != nil {
			t.Fatalf("Chat: %v", err)
		}
		defer st.Close()

		c, err := st.Recv()
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if c.Text != "раз" {
			t.Errorf("chunk text = %q, want раз", c.Text)
		}
		if _, err := st.Recv(); !errors.Is(err, io.EOF) {
			t.Errorf("Recv = %v, want io.EOF", err)
		}
	})
}

// --- Сценарий 5: Chat c создание новой сессии ---

func TestChatNewSession(t *testing.T) {
	longText := strings.Repeat("А", 50)
	wantTitle := strings.Repeat("А", 40)

	pathCh := make(chan string, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("/api/sessions", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("create session method = %s, want POST", r.Method)
		}
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode: %v", err)
		} else if body["title"] != wantTitle {
			t.Errorf("title = %q, want first 40 runes of the text", body["title"])
		}
		fmt.Fprint(w, `{"id":"sess-new"}`)
	})
	mux.HandleFunc("/api/sessions/sess-new/chat/stream", func(w http.ResponseWriter, r *http.Request) {
		pathCh <- r.URL.Path
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil && body["input"] != longText {
			t.Errorf("input = %q, want the full request text", body["input"])
		}
		fmt.Fprint(w, sseEvent("assistant.delta", `{"text":"ок"}`)+sseEvent("run.completed", `{}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	a := newTestAdapter(t, srv.URL)
	st, err := a.Chat(context.Background(), adapter.ChatRequest{Text: longText})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	defer st.Close()

	c, err := st.Recv()
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if c.Text != "ок" {
		t.Errorf("chunk text = %q, want ок", c.Text)
	}
	if _, err := st.Recv(); !errors.Is(err, io.EOF) {
		t.Errorf("Recv = %v, want io.EOF", err)
	}
	select {
	case p := <-pathCh:
		if p != "/api/sessions/sess-new/chat/stream" {
			t.Errorf("stream path = %q, want /api/sessions/sess-new/chat/stream", p)
		}
	default:
		t.Error("stream endpoint was not called")
	}
}

// --- Сценарий 6: Chat run.failed / run.cancelled ---

func TestChatRunFailed(t *testing.T) {
	t.Run("run_failed_with_message", func(t *testing.T) {
		sse := sseEvent("assistant.delta", `{"text":"часть ответа"}`) +
			sseEvent("run.failed", `{"message":"модель недоступна"}`)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, sse)
		}))
		defer srv.Close()

		a := newTestAdapter(t, srv.URL)
		st, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "sess-1", Text: "go"})
		if err != nil {
			t.Fatalf("Chat: %v", err)
		}
		defer st.Close()

		c, err := st.Recv()
		if err != nil {
			t.Fatalf("first Recv: %v", err)
		}
		if c.Text != "часть ответа" {
			t.Errorf("chunk text = %q, want часть ответа", c.Text)
		}
		_, err = st.Recv()
		if err == nil {
			t.Fatal("Recv after run.failed: want error, got nil")
		}
		if !strings.Contains(err.Error(), "модель недоступна") {
			t.Errorf("error = %v, want it to contain the event message", err)
		}
	})

	t.Run("run_cancelled", func(t *testing.T) {
		sse := sseEvent("run.cancelled", `{"error":"отменено пользователем"}`)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, sse)
		}))
		defer srv.Close()

		a := newTestAdapter(t, srv.URL)
		st, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "sess-1", Text: "go"})
		if err != nil {
			t.Fatalf("Chat: %v", err)
		}
		defer st.Close()

		_, err = st.Recv()
		if err == nil {
			t.Fatal("Recv after run.cancelled: want error, got nil")
		}
		if !strings.Contains(err.Error(), "отменено пользователем") {
			t.Errorf("error = %v, want it to contain the event message", err)
		}
	})
}

// --- Сценарий 7: отмена ctx во время стрима ---

func TestChatContextCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, sseEvent("assistant.delta", `{"text":"раз"}`))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		// Держим соединение открытым до обрыва со стороны клиента.
		<-r.Context().Done()
	}))
	defer srv.Close()

	a := newTestAdapter(t, srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := a.Chat(ctx, adapter.ChatRequest{SessionID: "sess-1", Text: "длинный вопрос"})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	defer st.Close()

	c, err := st.Recv()
	if err != nil {
		t.Fatalf("first Recv: %v", err)
	}
	if c.Text != "раз" {
		t.Errorf("chunk text = %q, want раз", c.Text)
	}

	cancel()
	if _, err := st.Recv(); !errors.Is(err, context.Canceled) {
		t.Errorf("Recv after cancel = %v, want context.Canceled", err)
	}
}

// --- Сценарий 8: Skills ---

func TestSkills(t *testing.T) {
	t.Run("object_with_skills", func(t *testing.T) {
		body := `{"skills":[
			{"name":"ta","description":"Индикаторы технического анализа","category":"trading"},
			{"name":"memory","description":"Долговременная память","category":""}
		]}`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/skills" {
				t.Errorf("path = %q, want /v1/skills", r.URL.Path)
			}
			fmt.Fprint(w, body)
		}))
		defer srv.Close()

		a := newTestAdapter(t, srv.URL)
		got, err := a.Skills(context.Background())
		if err != nil {
			t.Fatalf("Skills: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("len = %d, want 2", len(got))
		}
		if got[0].Name != "ta" || got[0].Description != "Индикаторы технического анализа" || got[0].Category != "trading" {
			t.Errorf("skill[0] = %+v", got[0])
		}
		if got[1].Name != "memory" || got[1].Category != "" {
			t.Errorf("skill[1] = %+v", got[1])
		}
	})

	t.Run("json_array", func(t *testing.T) {
		body := `[{"name":"risk","description":"Риск-менеджмент","category":"trading"}]`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, body)
		}))
		defer srv.Close()

		a := newTestAdapter(t, srv.URL)
		got, err := a.Skills(context.Background())
		if err != nil {
			t.Fatalf("Skills: %v", err)
		}
		if len(got) != 1 || got[0].Name != "risk" || got[0].Category != "trading" {
			t.Errorf("skills = %+v", got)
		}
	})
}

// --- Сценарий 9: Close идемпотентен; Recv после Close — ошибка ---

func TestStreamCloseIdempotent(t *testing.T) {
	sse := sseEvent("assistant.delta", `{"text":"привет"}`) + sseEvent("run.completed", `{}`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, sse)
	}))
	defer srv.Close()

	a := newTestAdapter(t, srv.URL)
	st, err := a.Chat(context.Background(), adapter.ChatRequest{SessionID: "sess-1", Text: "go"})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	defer st.Close()

	if err := st.Close(); err != nil {
		t.Errorf("first Close: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	if _, err := st.Recv(); err == nil {
		t.Error("Recv after Close: want error, got nil")
	} else if errors.Is(err, io.EOF) {
		t.Error("Recv after Close returned io.EOF; contract requires a distinct error")
	}
}