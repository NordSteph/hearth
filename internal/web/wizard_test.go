package web

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NordSteph/hearth/internal/wizard"
)

// errAutostartStub — ошибка для теста ветки 500 в /api/wizard/autostart.
var errAutostartStub = errors.New("stub autostart failure")

// wizardLoad — чтение состояния мастера из каталога данных тестовой среды.
func wizardLoad(t *testing.T, env *testEnv) wizard.State {
	t.Helper()
	st, err := wizard.Load(env.web.cfg.DataDir)
	if err != nil {
		t.Fatalf("wizard.Load: %v", err)
	}
	return st
}

func TestWizardPageServed(t *testing.T) {
	env := newTestEnv(t)
	resp, body := get(t, env, "/wizard")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /wizard = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Errorf("content-type = %q", ct)
	}
	for _, marker := range []string{"Hearth", "Автозапуск", "Агенты", "Туннель", "Телефон"} {
		if !strings.Contains(body, marker) {
			t.Errorf("wizard page missing marker %q", marker)
		}
	}
}

func TestWizardStateShape(t *testing.T) {
	env := newTestEnv(t)
	env.web.SeedCode("123456", time.Now().Add(5*time.Minute))
	resp, body := get(t, env, "/api/wizard/state")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/wizard/state = %d, want 200", resp.StatusCode)
	}
	var st struct {
		Completed     bool   `json:"completed"`
		TunnelConsent bool   `json:"tunnel_consent"`
		LocalURL      string `json:"local_url"`
		Agents        []struct {
			ID string `json:"id"`
		} `json:"agents"`
		Tunnel struct {
			Status string `json:"status"`
		} `json:"tunnel"`
		Code      string `json:"code"`
		QRURL     string `json:"qr_url"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := json.Unmarshal([]byte(body), &st); err != nil {
		t.Fatalf("decode state: %v (body: %s)", err, body)
	}
	if st.Completed || st.TunnelConsent {
		t.Errorf("fresh env must have zero wizard state: %+v", st)
	}
	if st.LocalURL == "" {
		t.Error("local_url must be set")
	}
	if len(st.Agents) != 1 {
		t.Errorf("agents = %d, want 1 (mock)", len(st.Agents))
	}
	if st.Tunnel.Status != "disabled" {
		t.Errorf("tunnel.status = %q, want disabled", st.Tunnel.Status)
	}
	if st.Code != "123456" || st.QRURL == "" || st.ExpiresAt == "" {
		t.Errorf("seeded code not surfaced: %+v", st)
	}
}

func TestWizardConsentTrueEnablesTunnel(t *testing.T) {
	env := newTestEnv(t)
	var hookCalls int
	env.web.SetTunnelConsentHook(func() { hookCalls++ })

	resp := postJSON(t, env, "/api/wizard/consent", map[string]any{"consent": true}, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST consent = %d, want 200", resp.StatusCode)
	}
	if hookCalls != 1 {
		t.Errorf("consent hook calls = %d, want 1", hookCalls)
	}
	if !env.web.cfg.Tunnel.Enabled {
		t.Error("cfg.Tunnel.Enabled must be true after consent")
	}
	// Конфиг сохранён на диск с включённым туннелем.
	cfgData, err := os.ReadFile(filepath.Join(env.web.cfg.DataDir, "config.json"))
	if err != nil {
		t.Fatalf("config.json not saved: %v", err)
	}
	if !strings.Contains(string(cfgData), `"enabled": true`) {
		t.Errorf("saved config lacks tunnel.enabled=true: %s", cfgData)
	}
	if st := wizardLoad(t, env); !st.TunnelConsent {
		t.Errorf("wizard.json tunnel_consent = %v, want true", st.TunnelConsent)
	}
}

func TestWizardConsentFalseRecordsOnly(t *testing.T) {
	env := newTestEnv(t)
	var hookCalls int
	env.web.SetTunnelConsentHook(func() { hookCalls++ })

	resp := postJSON(t, env, "/api/wizard/consent", map[string]any{"consent": false}, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST consent = %d, want 200", resp.StatusCode)
	}
	if hookCalls != 0 {
		t.Error("hook must not fire on consent=false")
	}
	if env.web.cfg.Tunnel.Enabled {
		t.Error("tunnel must stay disabled on consent=false")
	}
	if st := wizardLoad(t, env); st.TunnelConsent {
		t.Error("wizard.json tunnel_consent must be false")
	}
}

func TestWizardConsentBadBody(t *testing.T) {
	env := newTestEnv(t)
	resp := postJSON(t, env, "/api/wizard/consent", map[string]any{"consent": "yes"}, "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("POST consent with wrong type = %d, want 400", resp.StatusCode)
	}
}

func TestWizardCompleteWritesState(t *testing.T) {
	env := newTestEnv(t)
	resp := postJSON(t, env, "/api/wizard/complete", map[string]any{}, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST complete = %d, want 200", resp.StatusCode)
	}
	st := wizardLoad(t, env)
	if !st.Completed {
		t.Error("wizard.json completed must be true")
	}
	if st.CompletedAt == "" {
		t.Error("completed_at must be set")
	}
	if _, err := time.Parse(time.RFC3339, st.CompletedAt); err != nil {
		t.Errorf("completed_at not RFC3339: %q", st.CompletedAt)
	}
}

func TestWizardRoutesGoneAfterComplete(t *testing.T) {
	env := newTestEnv(t)
	postJSON(t, env, "/api/wizard/complete", map[string]any{}, "")
	for _, path := range []string{"/wizard", "/api/wizard/state"} {
		resp, _ := get(t, env, path)
		if resp.StatusCode != http.StatusGone {
			t.Errorf("GET %s after complete = %d, want 410", path, resp.StatusCode)
		}
	}
	resp := postJSON(t, env, "/api/wizard/consent", map[string]any{"consent": true}, "")
	if resp.StatusCode != http.StatusGone {
		t.Errorf("POST consent after complete = %d, want 410", resp.StatusCode)
	}
}

func TestWizardAutostartNoControllerIs501(t *testing.T) {
	env := newTestEnv(t)
	resp := postJSON(t, env, "/api/wizard/autostart", map[string]any{"enabled": true}, "")
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("POST autostart without controller = %d, want 501", resp.StatusCode)
	}
}

func TestWizardAutostartCallsController(t *testing.T) {
	env := newTestEnv(t)
	var got []bool
	env.web.SetAutostartController(func(enable bool) error {
		got = append(got, enable)
		return nil
	})
	resp := postJSON(t, env, "/api/wizard/autostart", map[string]any{"enabled": true}, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST autostart = %d, want 200", resp.StatusCode)
	}
	if len(got) != 1 || !got[0] {
		t.Errorf("controller calls = %v, want [true]", got)
	}
}

func TestWizardAutostartControllerErrorIs500(t *testing.T) {
	env := newTestEnv(t)
	env.web.SetAutostartController(func(enable bool) error {
		return errAutostartStub
	})
	resp := postJSON(t, env, "/api/wizard/autostart", map[string]any{"enabled": true}, "")
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("POST autostart with failing controller = %d, want 500", resp.StatusCode)
	}
}
