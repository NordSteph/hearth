package web

import (
	"net/http"
	"testing"
)

// TestAdminRoutesAbsentOnPublicListener — приёмка Hearth v1, этап 2, ТЗ
// «Безопасность»: по внешнему адресу (публичный листенер, который уходит в
// туннель) нельзя получить код сопряжения, открыть админку или мастер. Эти
// маршруты существуют только на админском листенере (127.0.0.1).
//
// Проверка IP-адреса здесь не помогает: запросы через туннель тоже приходят
// с 127.0.0.1, поэтому разделение сделано портами (ТЗ, этап 2).
func TestAdminRoutesAbsentOnPublicListener(t *testing.T) {
	env := newTestEnv(t)
	adminPaths := []string{
		"/",                     // админка (страница сервера)
		"/qr.png",               // QR-код сопряжения
		"/api/pair-code/new",    // код сопряжения
		"/api/devices/revoke",   // отзыв устройств
		"/api/server/state",     // API состояния
		"/wizard",               // мастер первого запуска
		"/api/wizard/state",     // состояние мастера
		"/api/wizard/consent",   // согласие мастера
		"/api/wizard/complete",  // завершение мастера
		"/api/wizard/autostart", // автозапуск мастера
	}
	for _, path := range adminPaths {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			req, err := http.NewRequest(method, env.srv.URL+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("%s %s: %v", method, path, err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusNotFound {
				t.Errorf("%s %s на публичном листенере: статус = %d, want 404", method, path, resp.StatusCode)
			}
		}
	}

	// Публичный листенер по-прежнему отдаёт свои маршруты.
	for _, path := range []string{"/healthz", "/app/"} {
		resp, err := http.Get(env.srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s на публичном листенере: статус = %d, want 200", path, resp.StatusCode)
		}
	}

	// Админский листенер отдаёт админские маршруты (404 означает, что
	// маршрут потерян; 401 на /api/server/state — штатный: нет токена).
	for _, path := range []string{"/", "/wizard", "/api/server/state"} {
		resp, err := http.Get(env.adminSrv.URL + path)
		if err != nil {
			t.Fatalf("admin GET %s: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			t.Errorf("admin GET %s: статус = 404, маршрут должен существовать", path)
		}
	}
}
