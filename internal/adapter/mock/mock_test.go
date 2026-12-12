package mock_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/NordSteph/hearth/internal/adapter/mock"
)

// collect читает стрим до io.EOF и возвращает склеенный текст и
// встречался ли Done-флаг.
func collect(t *testing.T, s adapter.Stream) (string, bool) {
	t.Helper()
	defer s.Close() // nolint:errcheck
	var sb strings.Builder
	gotDone := false
	for {
		c, err := s.Recv()
		if errors.Is(err, io.EOF) {
			return sb.String(), gotDone
		}
		if err != nil {
			t.Fatalf("Recv: unexpected error: %v", err)
		}
		sb.WriteString(c.Text)
		if c.Done {
			gotDone = true
		}
	}
}

func TestMockEchoStream(t *testing.T) {
	ctx := context.Background()
	m := mock.New()

	stream, err := m.Chat(ctx, adapter.ChatRequest{SessionID: "s1", Text: "привет"})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}

	got, done := collect(t, stream)
	if got != "Вы сказали: привет" {
		t.Errorf("echo mismatch: got %q, want %q", got, "Вы сказали: привет")
	}
	if !done {
		t.Error("expected Done flag on last chunk, got none")
	}
}

func TestMockSessions(t *testing.T) {
	ctx := context.Background()
	m := mock.New()

	for _, text := range []string{"первое", "второе"} {
		if _, err := m.Chat(ctx, adapter.ChatRequest{Text: text}); err != nil {
			t.Fatalf("Chat: %v", err)
		}
	}

	sessions, err := m.Sessions(ctx)
	if err != nil {
		t.Fatalf("Sessions: %v", err)
	}
	if len(sessions) != 2 {
		t.Fatalf("want 2 sessions, got %d", len(sessions))
	}
	if sessions[0].ID == sessions[1].ID {
		t.Errorf("session IDs must differ, both %q", sessions[0].ID)
	}
	if sessions[0].ID == "" || sessions[1].ID == "" {
		t.Error("session IDs must be non-empty")
	}
}

func TestRegistry_Unknown(t *testing.T) {
	r := adapter.NewRegistry()
	_, err := r.Get("nope")
	if !errors.Is(err, adapter.ErrUnknownAgent) {
		t.Fatalf("want ErrUnknownAgent, got %v", err)
	}
}

func TestRegistry_RegisterGetList(t *testing.T) {
	r := adapter.NewRegistry()
	m := mock.New()
	r.Register(m)

	got, err := r.Get("mock")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got != m {
		t.Error("Get returned a different agent instance")
	}

	list := r.List()
	if len(list) != 1 || list[0].ID() != "mock" {
		t.Errorf("List: got %+v, want single mock agent", list)
	}
}