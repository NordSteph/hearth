package web

import (
	"encoding/json"
	"net/http"
	"testing"
)

// getStateWithToken выполняет GET /api/server/state с опциональным Bearer-
// токеном и возвращает код ответа и decoded-тело.
func getStateWithToken(t *testing.T, env *testEnv, token string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, env.adminSrv.URL+"/api/server/state", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/server/state: %v", err)
	}
	defer resp.Body.Close()
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	return resp.StatusCode, body
}

// tunnelView извлекает объект "tunnel" из тела статуса.
func tunnelView(t *testing.T, body map[string]any) map[string]any {
	t.Helper()
	tun, ok := body["tunnel"].(map[string]any)
	if !ok {
		t.Fatalf("state body has no tunnel object: %v", body)
	}
	return tun
}

// Тесты фазы 3: статус-API отдаёт поле "tunnel" {status, url}.
// По умолчанию (провайдер не задан / туннель выключен) — disabled.

func TestState_TunnelDisabledByDefault(t *testing.T) {
	env := newTestEnv(t)
	status, body := getStateWithToken(t, env, env.token)
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200", status)
	}
	tun := tunnelView(t, body)
	if tun["status"] != "disabled" {
		t.Errorf("tunnel.status = %v, want disabled", tun["status"])
	}
	if tun["url"] != "" {
		t.Errorf("tunnel.url = %v, want empty", tun["url"])
	}
}

func TestState_TunnelProviderReported(t *testing.T) {
	env := newTestEnv(t)
	env.web.SetTunnelStatus(func() TunnelStatus {
		return TunnelStatus{Status: "online", URL: "https://abc-xyz.trycloudflare.com"}
	})
	status, body := getStateWithToken(t, env, env.token)
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200", status)
	}
	tun := tunnelView(t, body)
	if tun["status"] != "online" {
		t.Errorf("tunnel.status = %v, want online", tun["status"])
	}
	if tun["url"] != "https://abc-xyz.trycloudflare.com" {
		t.Errorf("tunnel.url = %v", tun["url"])
	}
}

func TestState_TunnelRequiresAuth(t *testing.T) {
	env := newTestEnv(t)
	// Без токена — 401 (существующий контракт requireOwner).
	if status, _ := getStateWithToken(t, env, ""); status != http.StatusUnauthorized {
		t.Errorf("no token: status = %d, want 401", status)
	}
	// Токен устройства (не owner) — 403.
	devToken, _ := pairDevice(t, env)
	if status, _ := getStateWithToken(t, env, devToken); status != http.StatusForbidden {
		t.Errorf("device token: status = %d, want 403", status)
	}
}
