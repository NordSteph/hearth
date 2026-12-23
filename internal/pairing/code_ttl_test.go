package pairing

import (
	"testing"
	"time"

	"github.com/NordSteph/hearth/internal/store"
)

// Hearth v1, этап 2 (ТЗ «Безопасность»): код сопряжения живёт НЕ БОЛЕЕ
// 5 минут. Тест проверяет верхнюю границу TTL; нижняя ( nonzero) —
// разумность, чтобы код не умирал мгновенно.
func TestNewCode_TTLAtMostFiveMinutes(t *testing.T) {
	svc, _ := newTestService(t)

	before := time.Now()
	code, expiresAt, err := svc.NewCode(store.RoleOwner, "ttl check")
	if err != nil {
		t.Fatalf("NewCode: %v", err)
	}
	if code == "" {
		t.Fatal("NewCode returned empty code")
	}
	ttl := expiresAt.Sub(before)
	// Допуск на время выполнения вызова (секунды); верхняя граница 5 минут —
	// требование ТЗ (старое значение 10 минут тест бы поймал).
	if ttl > 5*time.Minute+5*time.Second {
		t.Errorf("code TTL = %v, want <= 5m (ТЗ этап 2)", ttl)
	}
	if ttl <= 0 {
		t.Errorf("code TTL = %v, want > 0", ttl)
	}
}
