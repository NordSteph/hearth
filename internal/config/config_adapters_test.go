package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// writeConfigFile writes a raw config.json body into a fresh data dir and
// points HEARTH_DATA_DIR at it.
func writeConfigFile(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(body), 0o644); err != nil {
		t.Fatalf("write config.json: %v", err)
	}
	overrideDataDir(t, dir)
	return dir
}

func TestLoad_AdaptersStructuredFull(t *testing.T) {
	writeConfigFile(t, `{
  "listen_addr": "127.0.0.1:9090",
  "adapters": [
    {"type": "hermes", "name": "Hermes", "base_url": "http://127.0.0.1:8642", "api_key_env": "HEARTH_HERMES_API_KEY"},
    {"type": "openclaw", "name": "OpenClaw", "base_url": "ws://127.0.0.1:18789", "token_env": "HEARTH_OPENCLAW_TOKEN"}
  ]
}`)
	// Neutralize env overrides: applyDefaults replaces the config's
	// base_url with environment values unconditionally (review Task 5).
	t.Setenv("HEARTH_HERMES_BASE_URL", "")
	t.Setenv("HEARTH_OPENCLAW_BASE_URL", "")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.ListenAddr != "127.0.0.1:9090" {
		t.Fatalf("ListenAddr = %q, want 127.0.0.1:9090", cfg.ListenAddr)
	}
	if len(cfg.Agents) != 2 {
		t.Fatalf("len(Agents) = %d, want 2", len(cfg.Agents))
	}
	h := cfg.Agents[0]
	if h.Type != "hermes" || h.Name != "Hermes" || h.BaseURL != "http://127.0.0.1:8642" || h.APIKeyEnv != "HEARTH_HERMES_API_KEY" {
		t.Fatalf("hermes entry = %+v", h)
	}
	o := cfg.Agents[1]
	if o.Type != "openclaw" || o.Name != "OpenClaw" || o.BaseURL != "ws://127.0.0.1:18789" || o.TokenEnv != "HEARTH_OPENCLAW_TOKEN" {
		t.Fatalf("openclaw entry = %+v", o)
	}
	// Legacy string view stays in sync (phase-1 compat).
	if strings.Join(cfg.Adapters, ",") != "hermes,openclaw" {
		t.Fatalf("Adapters = %v, want [hermes openclaw]", cfg.Adapters)
	}
}

func TestLoad_AdaptersMissingKeyDefaultsToMock(t *testing.T) {
	// Phase-1 config without an "adapters" key keeps working.
	writeConfigFile(t, `{"listen_addr": "127.0.0.1:8888"}`)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.Adapters) != 1 || cfg.Adapters[0] != "mock" {
		t.Fatalf("Adapters = %v, want [mock]", cfg.Adapters)
	}
	if len(cfg.Agents) != 1 || cfg.Agents[0].Type != "mock" {
		t.Fatalf("Agents = %+v, want single mock", cfg.Agents)
	}
}

func TestLoad_AdaptersEmptyListDefaultsToMock(t *testing.T) {
	writeConfigFile(t, `{"adapters": []}`)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.Agents) != 1 || cfg.Agents[0].Type != "mock" {
		t.Fatalf("Agents = %+v, want single mock", cfg.Agents)
	}
	if len(cfg.Adapters) != 1 || cfg.Adapters[0] != "mock" {
		t.Fatalf("Adapters = %v, want [mock]", cfg.Adapters)
	}
}

func TestLoad_AdaptersLegacyStrings(t *testing.T) {
	writeConfigFile(t, `{"adapters": ["mock", "hermes"]}`)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.Agents) != 2 || cfg.Agents[0].Type != "mock" || cfg.Agents[1].Type != "hermes" {
		t.Fatalf("Agents = %+v, want [mock hermes]", cfg.Agents)
	}
	// The legacy string form still gets phase-2 defaults applied.
	if cfg.Agents[1].BaseURL != "http://127.0.0.1:8642" || cfg.Agents[1].APIKeyEnv != "HEARTH_HERMES_API_KEY" {
		t.Fatalf("hermes defaults not applied: %+v", cfg.Agents[1])
	}
}

func TestLoad_AdaptersTypeDefaults(t *testing.T) {
	writeConfigFile(t, `{"adapters": [{"type": "hermes"}, {"type": "openclaw"}]}`)
	t.Setenv("HEARTH_HERMES_BASE_URL", "")
	t.Setenv("HEARTH_OPENCLAW_BASE_URL", "")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	h, o := cfg.Agents[0], cfg.Agents[1]
	if h.BaseURL != "http://127.0.0.1:8642" || h.APIKeyEnv != "HEARTH_HERMES_API_KEY" {
		t.Fatalf("hermes defaults = %+v", h)
	}
	if o.BaseURL != "ws://127.0.0.1:18789" || o.TokenEnv != "HEARTH_OPENCLAW_TOKEN" {
		t.Fatalf("openclaw defaults = %+v", o)
	}
}

func TestLoad_AdaptersEnvOverridesBaseURL(t *testing.T) {
	writeConfigFile(t, `{"adapters": [
    {"type": "hermes", "base_url": "http://127.0.0.1:8642"},
    {"type": "openclaw", "base_url": "ws://127.0.0.1:18789"}
  ]}`)
	t.Setenv("HEARTH_HERMES_BASE_URL", "http://127.0.0.1:19999")
	t.Setenv("HEARTH_OPENCLAW_BASE_URL", "ws://127.0.0.1:29999")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Agents[0].BaseURL != "http://127.0.0.1:19999" {
		t.Fatalf("hermes base_url not overridden: %q", cfg.Agents[0].BaseURL)
	}
	if cfg.Agents[1].BaseURL != "ws://127.0.0.1:29999" {
		t.Fatalf("openclaw base_url not overridden: %q", cfg.Agents[1].BaseURL)
	}
}

func TestLoad_AdaptersUnknownType(t *testing.T) {
	writeConfigFile(t, `{"adapters": [{"type": "telegram"}]}`)
	_, err := Load()
	if err == nil {
		t.Fatal("Load must fail on unknown adapter type")
	}
	msg := err.Error()
	if !strings.Contains(msg, "telegram") {
		t.Fatalf("error must name the bad type, got: %v", err)
	}
	for _, allowed := range []string{"mock", "hermes", "openclaw"} {
		if !strings.Contains(msg, allowed) {
			t.Fatalf("error must enumerate allowed types (missing %q): %v", allowed, err)
		}
	}
}

func TestLoad_AdaptersTokenValueRejected(t *testing.T) {
	cases := []string{
		`{"adapters": [{"type": "hermes", "token": "sk-leak"}]}`,
		`{"adapters": [{"type": "hermes", "api_key": "sk-leak"}]}`,
		`{"adapters": [{"type": "openclaw", "gateway_token": "tok-secret"}]}`,
		`{"token": "sk-leak", "adapters": []}`,
	}
	for _, body := range cases {
		writeConfigFile(t, body)
		_, err := Load()
		if err == nil {
			t.Fatalf("Load must reject inline secret values: %s", body)
		}
		// The parse error must never echo the secret value itself.
		if strings.Contains(err.Error(), "sk-leak") || strings.Contains(err.Error(), "tok-secret") {
			t.Fatalf("parse error leaks the secret value: %v", err)
		}
	}
}

func TestLoad_AdaptersUnknownField(t *testing.T) {
	writeConfigFile(t, `{"adapters": [{"type": "mock", "baseurl": "http://x"}]}`)
	_, err := Load()
	if err == nil {
		t.Fatal("Load must reject unknown fields in adapter entries")
	}
	if !strings.Contains(err.Error(), "baseurl") {
		t.Fatalf("error must name the unknown field, got: %v", err)
	}
}

func TestSaveLoad_AdaptersStructuredRoundTrip(t *testing.T) {
	dir := t.TempDir()
	overrideDataDir(t, dir)
	// Neutralize env overrides so the round trip compares config values.
	t.Setenv("HEARTH_HERMES_BASE_URL", "")
	t.Setenv("HEARTH_OPENCLAW_BASE_URL", "")
	cfg, err := Load() // defaults
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg.Agents = []AdapterEntry{
		{Type: "hermes", Name: "Hermes", BaseURL: "http://127.0.0.1:8642", APIKeyEnv: "HEARTH_HERMES_API_KEY"},
		{Type: "openclaw", Name: "OpenClaw", BaseURL: "ws://127.0.0.1:18789", TokenEnv: "HEARTH_OPENCLAW_TOKEN"},
	}
	if err := cfg.Save(); err != nil {
		t.Fatalf("Save: %v", err)
	}
	cfg2, err := Load()
	if err != nil {
		t.Fatalf("Load after Save: %v", err)
	}
	if len(cfg2.Agents) != 2 ||
		cfg2.Agents[0] != cfg.Agents[0] ||
		cfg2.Agents[1] != cfg.Agents[1] {
		t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", cfg2.Agents, cfg.Agents)
	}
}

// Hearth v1, этап 3 (задача 3.3): attach_command — путь к CLI Hermes для
// gateway attach (адаптер hermesgw). Живая приёмка 3.5 вскрыла: поле есть
// в AdapterEntry и пишется MarshalJSON, но отсутствовало в allow-листе
// parseAdapterEntry — Load отвергал валидный конфиг, а round-trip Save/Load
// терял поле.

func TestLoad_AdaptersAttachCommand(t *testing.T) {
	writeConfigFile(t, `{"adapters": [{"type": "hermes", "attach_command": "E:/tools/hermes.exe"}]}`)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Agents[0].AttachCommand != "E:/tools/hermes.exe" {
		t.Fatalf("attach_command not parsed: %+v", cfg.Agents[0])
	}
}

func TestSaveLoad_AdaptersAttachCommandRoundTrip(t *testing.T) {
	dir := t.TempDir()
	overrideDataDir(t, dir)
	cfg, err := Load() // defaults
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg.Agents = []AdapterEntry{
		{Type: "hermes", Name: "Hermes", AttachCommand: "E:/tools/hermes.exe"},
	}
	if err := cfg.Save(); err != nil {
		t.Fatalf("Save: %v", err)
	}
	cfg2, err := Load()
	if err != nil {
		t.Fatalf("Load after Save: %v", err)
	}
	if cfg2.Agents[0].AttachCommand != "E:/tools/hermes.exe" {
		t.Fatalf("attach_command lost on round trip: %+v", cfg2.Agents[0])
	}
}
