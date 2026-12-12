package config

import (
	"os"
	"path/filepath"
	"testing"
)

// overrideDataDir lets tests point Load() at a temporary directory
// (mirrors the --data-dir flag / HEARTH_DATA_DIR override used in main).
func overrideDataDir(t *testing.T, dir string) {
	t.Helper()
	t.Setenv("HEARTH_DATA_DIR", dir)
}

func TestLoad_CreatesDefaults(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "hearth-data") // does not exist yet
	overrideDataDir(t, dir)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.ListenAddr != "127.0.0.1:8787" {
		t.Errorf("ListenAddr = %q, want %q", cfg.ListenAddr, "127.0.0.1:8787")
	}
	if len(cfg.Adapters) != 1 || cfg.Adapters[0] != "mock" {
		t.Errorf("Adapters = %v, want [mock]", cfg.Adapters)
	}
	if cfg.DataDir != dir {
		t.Errorf("DataDir = %q, want %q", cfg.DataDir, dir)
	}

	// directory must have been created
	if fi, err := os.Stat(dir); err != nil || !fi.IsDir() {
		t.Errorf("DataDir not created: stat err = %v", err)
	}
	// config.json must have been written
	if fi, err := os.Stat(filepath.Join(dir, "config.json")); err != nil || fi.IsDir() {
		t.Errorf("config.json not created: stat err = %v", err)
	}
}

func TestSaveLoad_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	overrideDataDir(t, dir)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	cfg.ListenAddr = "0.0.0.0:9999"
	if err := cfg.Save(); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	cfg2, err := Load()
	if err != nil {
		t.Fatalf("Load() after Save error = %v", err)
	}
	if cfg2.ListenAddr != "0.0.0.0:9999" {
		t.Errorf("ListenAddr after round trip = %q, want %q", cfg2.ListenAddr, "0.0.0.0:9999")
	}
	if len(cfg2.Adapters) != 1 || cfg2.Adapters[0] != "mock" {
		t.Errorf("Adapters after round trip = %v, want [mock]", cfg2.Adapters)
	}
}
