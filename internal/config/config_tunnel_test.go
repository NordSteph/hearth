package config

import (
	"strings"
	"testing"
)

// Тесты секции "tunnel" (фаза 3). Ключевое требование: по умолчанию
// туннель выключен, а старые конфиги (без секции tunnel) продолжают работать.

func TestLoad_TunnelDefaultsDisabled(t *testing.T) {
	writeConfigFile(t, `{"listen_addr": "127.0.0.1:9090"}`)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Tunnel.Enabled {
		t.Error("tunnel must be disabled by default")
	}
	if cfg.Tunnel.BinPath != "" {
		t.Errorf("default BinPath must be empty, got %q", cfg.Tunnel.BinPath)
	}
	// local_port по умолчанию = порт слушателя демона.
	if cfg.Tunnel.LocalPort != 9090 {
		t.Errorf("default LocalPort = %d, want 9090 (listen port)", cfg.Tunnel.LocalPort)
	}
}

func TestLoad_TunnelSectionParsed(t *testing.T) {
	writeConfigFile(t, `{
  "listen_addr": "127.0.0.1:8787",
  "tunnel": {"enabled": true, "bin_path": "C:/tools/cloudflared.exe", "local_port": 9191}
}`)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !cfg.Tunnel.Enabled {
		t.Error("Tunnel.Enabled = false, want true")
	}
	if cfg.Tunnel.BinPath != "C:/tools/cloudflared.exe" {
		t.Errorf("Tunnel.BinPath = %q", cfg.Tunnel.BinPath)
	}
	if cfg.Tunnel.LocalPort != 9191 {
		t.Errorf("Tunnel.LocalPort = %d, want 9191", cfg.Tunnel.LocalPort)
	}
}

func TestLoad_TunnelProtocolAccepted(t *testing.T) {
	// protocol — настраиваемый параметр cloudflared (http2 на сетях, где
	// sustained-QUIC-стримы рвутся). Парсер обязан принять поле и пробросить
	// значение в TunnelConfig.Protocol.
	writeConfigFile(t, `{"tunnel": {"enabled": true, "protocol": "http2"}}`)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load with tunnel.protocol must succeed: %v", err)
	}
	if cfg.Tunnel.Protocol != "http2" {
		t.Errorf("Tunnel.Protocol = %q, want %q", cfg.Tunnel.Protocol, "http2")
	}
}

func TestLoad_TunnelOldConfigStillLoads(t *testing.T) {
	// Конфиг фаз 1–2 без секции tunnel: парсится, туннель выключен.
	writeConfigFile(t, `{"listen_addr": "127.0.0.1:8787", "adapters": [{"type": "mock"}]}`)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load of a pre-tunnel config must succeed: %v", err)
	}
	if cfg.Tunnel.Enabled {
		t.Error("tunnel must stay disabled for old configs")
	}
	if len(cfg.Agents) != 1 || cfg.Agents[0].Type != AdapterTypeMock {
		t.Errorf("agents = %+v, want one mock adapter", cfg.Agents)
	}
}

func TestLoad_TunnelUnknownFieldRejected(t *testing.T) {
	writeConfigFile(t, `{"tunnel": {"enabled": true, "bogus": 1}}`)
	_, err := Load()
	if err == nil {
		t.Fatal("Load must reject unknown fields inside tunnel")
	}
	if !strings.Contains(err.Error(), "bogus") {
		t.Errorf("error must name the offending field, got: %v", err)
	}
}

func TestLoad_TunnelSecretFieldRejected(t *testing.T) {
	// Секретные значения в конфиге запрещены вообще (правило пакета config);
	// сканер должен поймать и вложенное поле внутри tunnel.
	writeConfigFile(t, `{"tunnel": {"token": "abc123"}}`)
	_, err := Load()
	if err == nil {
		t.Fatal("Load must reject inline secret values inside tunnel")
	}
}

func TestLoad_TunnelPortOutOfRange(t *testing.T) {
	writeConfigFile(t, `{"tunnel": {"local_port": 70000}}`)
	if _, err := Load(); err == nil {
		t.Error("Load must reject local_port 70000")
	}
	writeConfigFile(t, `{"tunnel": {"local_port": -1}}`)
	if _, err := Load(); err == nil {
		t.Error("Load must reject negative local_port")
	}
}

func TestSaveLoad_TunnelRoundTrip(t *testing.T) {
	overrideDataDir(t, t.TempDir())
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg.Tunnel = TunnelConfig{Enabled: true, BinPath: "C:/x/cloudflared.exe", LocalPort: 9191, BeaconPort: 51821}
	if err := cfg.Save(); err != nil {
		t.Fatalf("Save: %v", err)
	}
	cfg2, err := Load()
	if err != nil {
		t.Fatalf("Load after Save: %v", err)
	}
	if cfg2.Tunnel != (TunnelConfig{Enabled: true, BinPath: "C:/x/cloudflared.exe", LocalPort: 9191, BeaconPort: 51821}) {
		t.Errorf("round trip lost the tunnel section: %+v", cfg2.Tunnel)
	}
}