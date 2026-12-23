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

// TestTunnelBeaconPortDefault: when beacon_port is absent, Load defaults
// it to 51821 (phase-3 task 4). The first Load only creates the default
// file; defaults are applied on the second one.
func TestTunnelBeaconPortDefault(t *testing.T) {
	dir := t.TempDir()
	overrideDataDir(t, dir)

	if _, err := Load(); err != nil {
		t.Fatalf("first Load() error = %v", err)
	}
	cfg, err := Load()
	if err != nil {
		t.Fatalf("second Load() error = %v", err)
	}
	if cfg.Tunnel.BeaconPort != 51821 {
		t.Errorf("BeaconPort = %d, want 51821", cfg.Tunnel.BeaconPort)
	}
}

// TestTunnelBeaconPortCustom: an explicit beacon_port is accepted and
// survives a save/load round trip.
func TestTunnelBeaconPortCustom(t *testing.T) {
	writeConfigFile(t, `{"listen_addr":"127.0.0.1:8787","adapters":["mock"],"tunnel":{"enabled":true,"beacon_port":12345}}`)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Tunnel.BeaconPort != 12345 {
		t.Errorf("BeaconPort = %d, want 12345", cfg.Tunnel.BeaconPort)
	}

	if err := cfg.Save(); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	cfg2, err := Load()
	if err != nil {
		t.Fatalf("Load() after Save error = %v", err)
	}
	if cfg2.Tunnel.BeaconPort != 12345 {
		t.Errorf("BeaconPort after round trip = %d, want 12345", cfg2.Tunnel.BeaconPort)
	}
}

// TestTunnelBeaconPortOutOfRange: a beacon_port outside 1-65535 fails
// Load early, like local_port (phase-3 task 4).
func TestTunnelBeaconPortOutOfRange(t *testing.T) {
	writeConfigFile(t, `{"listen_addr":"127.0.0.1:8787","adapters":["mock"],"tunnel":{"enabled":true,"beacon_port":70000}}`)

	if _, err := Load(); err == nil {
		t.Fatal("Load() with beacon_port 70000: want error, got nil")
	}
}

// --- admin_listen_addr (Hearth v1, этап 2, ТЗ «Безопасность») ---------------
//
// Админка, мастер, код и QR живут на отдельном листенере, привязанном к
// 127.0.0.1, и в туннель не попадают. Конфиг обязан: отдавать значение по
// умолчанию, сохранять его при round-trip и отклонять небезопасные формы.

func TestAdminListenAddr_Default(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "hearth-data")
	overrideDataDir(t, dir)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.AdminListenAddr != "127.0.0.1:8788" {
		t.Errorf("AdminListenAddr = %q, want %q", cfg.AdminListenAddr, "127.0.0.1:8788")
	}
}

func TestAdminListenAddr_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	overrideDataDir(t, dir)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	cfg.AdminListenAddr = "127.0.0.1:9001"
	if err := cfg.Save(); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	cfg2, err := Load()
	if err != nil {
		t.Fatalf("Load() after Save error = %v", err)
	}
	if cfg2.AdminListenAddr != "127.0.0.1:9001" {
		t.Errorf("AdminListenAddr after round trip = %q, want %q", cfg2.AdminListenAddr, "127.0.0.1:9001")
	}
}

func TestAdminListenAddr_RejectsNonLoopback(t *testing.T) {
	cases := []string{"0.0.0.0:8788", ":8788", "192.168.1.10:8788", "[::]:8788"}
	for _, addr := range cases {
		dir := t.TempDir()
		overrideDataDir(t, dir)
		body := `{"listen_addr":"127.0.0.1:8787","admin_listen_addr":"` + addr + `","adapters":["mock"]}`
		if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(); err == nil {
			t.Errorf("Load() with admin_listen_addr %q: want error (не loopback), got nil", addr)
		}
	}
}

func TestAdminListenAddr_RejectsSamePortAsPublic(t *testing.T) {
	dir := t.TempDir()
	overrideDataDir(t, dir)
	body := `{"listen_addr":"127.0.0.1:8787","admin_listen_addr":"127.0.0.1:8787","adapters":["mock"]}`
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(); err == nil {
		t.Error("Load() with admin_listen_addr equal to listen_addr: want error, got nil")
	}
}

func TestAdminListenAddr_LoopbackFormsAccepted(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:8788", "localhost:8788", "[::1]:8788"} {
		dir := t.TempDir()
		overrideDataDir(t, dir)
		body := `{"listen_addr":"127.0.0.1:8787","admin_listen_addr":"` + addr + `","adapters":["mock"]}`
		if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load()
		if err != nil {
			t.Errorf("Load() with admin_listen_addr %q: unexpected error %v", addr, err)
			continue
		}
		if cfg.AdminListenAddr != addr {
			t.Errorf("AdminListenAddr = %q, want %q", cfg.AdminListenAddr, addr)
		}
	}
}
