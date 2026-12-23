package config

import (
	"os"
	"path/filepath"
	"testing"
)

// TestReleaseExampleConfigLoads проверяет, что шаблон конфигурации из
// release-архива (release/config.example.json) валиден для config.Load —
// иначе пользователь получит отказ демона после распаковки.
// Load() берёт каталог данных из HEARTH_DATA_DIR, поэтому подменяем его
// через t.Setenv и кладём шаблон как config.json в темп-каталог.
func TestReleaseExampleConfigLoads(t *testing.T) {
	path := filepath.Join("..", "..", "release", "config.example.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read example config: %v", err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, configFileName), data, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HEARTH_DATA_DIR", dir)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load(example config): %v", err)
	}
	if cfg.ListenAddr != "127.0.0.1:8787" {
		t.Errorf("ListenAddr = %q, want 127.0.0.1:8787", cfg.ListenAddr)
	}
	if len(cfg.Agents) != 2 {
		t.Fatalf("Agents = %d, want 2 (hermes + openclaw)", len(cfg.Agents))
	}
	if cfg.Agents[0].Type != "hermes" || cfg.Agents[1].Type != "openclaw" {
		t.Errorf("agent types: %+v", cfg.Agents)
	}
	if cfg.Tunnel.Enabled {
		t.Error("example config must ship with tunnel disabled")
	}
}
