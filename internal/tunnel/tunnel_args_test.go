// Пакет internal/tunnel — тесты сборки аргументов командной строки cloudflared.
// Протокол туннеля вынесен в настраиваемый параметр: на сетях, где UDP/QUIC
// рвётся (sustained-стримы падают по таймауту), коннектор должен уметь
// принудительно работать по http2 (TCP). Пустой протокол = дефолт cloudflared.
package tunnel

import "testing"

// TestTunnelArgs проверяет, что tunnelArgs собирает базовую команду quick
// tunnel и, когда протокол задан, добавляет явный флаг --protocol <proto>.
func TestTunnelArgs(t *testing.T) {
	const target = "http://127.0.0.1:8787"

	// Протокол пуст — базовые аргументы, флага --protocol нет (дефолт cloudflared).
	base := tunnelArgs(target, "")
	wantBase := []string{"tunnel", "--url", target}
	if len(base) != len(wantBase) {
		t.Fatalf("base args = %v, want %v", base, wantBase)
	}
	for i := range wantBase {
		if base[i] != wantBase[i] {
			t.Fatalf("base args[%d] = %q, want %q (full: %v)", i, base[i], wantBase[i], base)
		}
	}
	for _, a := range base {
		if a == "--protocol" {
			t.Fatalf("base args must not contain --protocol: %v", base)
		}
	}

	// Протокол задан — в хвосте добавляется --protocol <proto>.
	withP := tunnelArgs(target, "http2")
	wantP := []string{"tunnel", "--url", target, "--protocol", "http2"}
	if len(withP) != len(wantP) {
		t.Fatalf("protocol args = %v, want %v", withP, wantP)
	}
	for i := range wantP {
		if withP[i] != wantP[i] {
			t.Fatalf("protocol args[%d] = %q, want %q (full: %v)", i, withP[i], wantP[i], withP)
		}
	}
}