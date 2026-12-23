package hub

import (
	"testing"

	"github.com/NordSteph/hearth/internal/store"
)

// TestAcceptance_Stage2_NoTokenNoCommands — приёмка Hearth v1, этап 2, ТЗ
// «Безопасность»: без токена не выполняется ни одна команда агенту. Все
// пост-авторизационные команды протокола (protocol.go) отправляются
// неавторизованному соединению; каждая обязана получить
// auth.err{unauthorized}. После этого демон жив: сопряжение по валидному
// коду и выполнение команды succeed.
func TestAcceptance_Stage2_NoTokenNoCommands(t *testing.T) {
	env := newTestEnv(t)
	c := dial(t, env)
	commands := []map[string]any{
		{"type": "agents.list", "req_id": "acc1"},
		{"type": "chat.send", "req_id": "acc2", "agent": "mock", "text": "hi"},
		{"type": "sessions.list", "req_id": "acc3"},
		{"type": "devices.list", "req_id": "acc4"},
		{"type": "device.revoke", "req_id": "acc5", "id": "no-such-device"},
		{"type": "history.sessions", "req_id": "acc6"},
		{"type": "history.messages", "req_id": "acc7", "session_id": "no-such-session"},
	}
	for _, msg := range commands {
		sendMsg(t, c, msg)
		m := readMsg(t, c)
		if m["type"] != "auth.err" || strField(t, m, "error") != "unauthorized" {
			t.Fatalf("%v: want auth.err{unauthorized}, got %v", msg["type"], m)
		}
	}

	// Демон жив: сопряжение по валидному коду и команда после авторизации
	// выполняются.
	code, _, err := env.pair.NewCode(store.RoleOwner, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	token, _, _ := pairDevice(t, c, code, "laptop")
	authDevice(t, c, token)
	sendMsg(t, c, map[string]any{"type": "agents.list", "req_id": "acc8"})
	m := readMsg(t, c)
	if m["type"] != "agents.list" {
		t.Fatalf("want agents.list after auth, got %v", m)
	}
}
