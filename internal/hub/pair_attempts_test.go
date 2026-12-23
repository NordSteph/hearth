package hub

import (
	"testing"
	"time"
)

// Hearth v1, этап 2 (ТЗ «Безопасность»): число попыток ввода кода
// сопряжения ограничено. После maxPairAttempts неудачных pair-попыток
// соединение должно закрываться — перебор кода с одного клиента
// останавливается.
func TestPair_AttemptLimitClosesConnection(t *testing.T) {
	env := newTestEnv(t)
	c := dial(t, env)

	for i := 1; i <= maxPairAttempts; i++ {
		sendMsg(t, c, map[string]any{"type": "pair", "code": "WRONGCODE", "device_name": "brute"})
		m := readMsg(t, c)
		if m["type"] != "pair.err" {
			t.Fatalf("attempt %d: want pair.err, got %v", i, m["type"])
		}
	}

	// После исчерпания попыток соединение закрывается: чтение даёт ошибку.
	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := c.ReadMessage(); err == nil {
		t.Error("want connection closed after attempt limit, got a message")
	}
}
