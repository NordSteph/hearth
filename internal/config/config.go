// Package config loads and saves the hearthd configuration.
//
// The on-disk format is JSON (config.json). The "adapters" section accepts
// two forms for backward compatibility:
//
//   - phase-1 legacy: a list of type names, e.g. ["mock"];
//   - phase-2 structured: a list of objects with type/name/base_url and
//     *_env fields, e.g. {"type": "hermes", "api_key_env": "MY_KEY"}.
//
// Secret VALUES must never appear in the config file: any field that looks
// like a token/key/secret/password (and is not an *_env name reference)
// makes parsing fail. Tokens are read from the environment at runtime, by
// the name given in api_key_env / token_env.
package config

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	defaultListenAddr = "127.0.0.1:8787"
	configFileName    = "config.json"
	// defaultBeaconPort is the UDP port of the LAN beacon ("HEARTH1 <url>");
	// mirrors beacon.DefaultPort (phase-3 task 4).
	defaultBeaconPort = 51821
	// DefaultAdminListenAddr — адрес админского листенера по умолчанию
	// (Hearth v1, этап 2, ТЗ «Безопасность»): админка, мастер, код и QR
	// вынесены на отдельный порт, привязанный к 127.0.0.1, в туннель не
	// попадают.
	DefaultAdminListenAddr = "127.0.0.1:8788"
)

// Adapter type names understood by the daemon.
const (
	AdapterTypeMock     = "mock"
	AdapterTypeHermes   = "hermes"
	AdapterTypeOpenClaw = "openclaw"
)

// Per-type defaults and environment overrides.
const (
	defaultHermesBaseURL   = "http://127.0.0.1:8642"
	defaultOpenClawBaseURL = "ws://127.0.0.1:18789"
	defaultHermesAPIKeyEnv = "HEARTH_HERMES_API_KEY"
	defaultOpenClawTokenEn = "HEARTH_OPENCLAW_TOKEN"
	envHermesBaseURL       = "HEARTH_HERMES_BASE_URL"
	envOpenClawBaseURL     = "HEARTH_OPENCLAW_BASE_URL"
)

// AdapterEntry is one structured entry of the "adapters" section.
// All fields are optional except Type; empty fields get per-type defaults
// in Load (base_url, *_env) or stay empty (name).
type AdapterEntry struct {
	Type          string `json:"type"`
	Name          string `json:"name,omitempty"`
	BaseURL       string `json:"base_url,omitempty"`
	APIKeyEnv     string `json:"api_key_env,omitempty"`    // hermes: ENV name with Bearer token
	TokenEnv      string `json:"token_env,omitempty"`      // openclaw: ENV name with gateway token
	AttachCommand string `json:"attach_command,omitempty"` // hermesgw: path to hermes CLI for gateway attach
}

// TunnelConfig is the phase-3 "tunnel" section: a cloudflared quick tunnel
// (trycloudflare) that gives the daemon public access. Disabled by default:
// without it the daemon behaves exactly as before phase 3.
type TunnelConfig struct {
	// Enabled turns the tunnel on. Default false.
	Enabled bool `json:"enabled"`
	// BinPath optionally points at a pre-installed cloudflared binary.
	// When empty, the daemon downloads the pinned release into the data dir.
	BinPath string `json:"bin_path,omitempty"`
	// LocalPort is the local HTTP port the tunnel exposes. Default: the
	// daemon's listen port (parsed from ListenAddr).
	LocalPort int `json:"local_port,omitempty"`
	// BeaconPort is the UDP port of the LAN beacon that advertises the
	// public tunnel URL on the local network ("HEARTH1 <url>", phase-3
	// task 4). Default 51821; validated even while the tunnel is disabled.
	BeaconPort int `json:"beacon_port,omitempty"`
	// Protocol optionally forces the cloudflared connector protocol (for
	// example "http2"). Empty leaves cloudflared's default (auto). Networks
	// that break sustained QUIC/UDP streams need "http2" to keep the tunnel
	// connected; see internal/tunnel.ExecLauncher.
	Protocol string `json:"protocol,omitempty"`
}

// Config is the on-disk hearthd configuration.
type Config struct {
	ListenAddr string `json:"listen_addr"`
	// AdminListenAddr — отдельный листенер для админки, мастера первого
	// запуска, кода сопряжения и QR (Hearth v1, этап 2, ТЗ
	// «Безопасность»). Обязан быть привязан к 127.0.0.1 и не может
	// совпадать по порту с публичным ListenAddr; в туннель не попадает.
	AdminListenAddr string `json:"admin_listen_addr"`
	DataDir         string `json:"data_dir"`
	// Adapters is the phase-1 legacy view: adapter type names. It is kept
	// in sync with Agents by Load/Save so phase-1 consumers and tests keep
	// working; new code should read Agents.
	Adapters []string `json:"adapters"`
	// Agents is the structured phase-2 view of the same section.
	Agents []AdapterEntry `json:"-"`
	// Tunnel is the phase-3 cloudflared quick-tunnel section.
	Tunnel TunnelConfig `json:"tunnel"`
}

// UnmarshalJSON accepts both the legacy string list and the structured
// object list for "adapters", and rejects inline secret values anywhere in
// the document (top level or inside adapter entries).
func (c *Config) UnmarshalJSON(data []byte) error {
	var raw struct {
		ListenAddr      string          `json:"listen_addr"`
		AdminListenAddr string          `json:"admin_listen_addr"`
		DataDir         string          `json:"data_dir"`
		Adapters        json.RawMessage `json:"adapters"`
		Tunnel          json.RawMessage `json:"tunnel"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if err := rejectSecretFields(data); err != nil {
		return err
	}
	c.ListenAddr = raw.ListenAddr
	c.AdminListenAddr = raw.AdminListenAddr
	c.DataDir = raw.DataDir

	entries, err := parseAdapters(raw.Adapters)
	if err != nil {
		return err
	}
	c.Agents = entries
	c.Adapters = adapterTypeNames(entries)

	tunnelCfg, err := parseTunnel(raw.Tunnel)
	if err != nil {
		return err
	}
	c.Tunnel = tunnelCfg
	return nil
}

// MarshalJSON writes the structured form of the "adapters" section (one
// source of truth: Agents). The legacy string form is still accepted on
// input; output is stable across save/load round trips.
func (c Config) MarshalJSON() ([]byte, error) {
	agents := c.Agents
	if len(agents) == 0 {
		// Fall back to the legacy string list if Agents was not populated.
		for _, name := range c.Adapters {
			agents = append(agents, AdapterEntry{Type: name})
		}
	}
	if len(agents) == 0 {
		agents = []AdapterEntry{{Type: AdapterTypeMock}}
	}
	out := struct {
		ListenAddr      string         `json:"listen_addr"`
		AdminListenAddr string         `json:"admin_listen_addr"`
		DataDir         string         `json:"data_dir"`
		Adapters        []AdapterEntry `json:"adapters"`
		Tunnel          TunnelConfig   `json:"tunnel"`
	}{
		ListenAddr:      c.ListenAddr,
		AdminListenAddr: c.AdminListenAddr,
		DataDir:         c.DataDir,
		Adapters:        agents,
		Tunnel:          c.Tunnel,
	}
	return json.MarshalIndent(out, "", "  ")
}

// parseAdapters decodes the raw "adapters" value: either a list of type
// name strings (phase-1) or a list of objects (phase-2).
func parseAdapters(raw json.RawMessage) ([]AdapterEntry, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	// Legacy form: ["mock", ...]
	var names []string
	if err := json.Unmarshal(raw, &names); err == nil {
		entries := make([]AdapterEntry, 0, len(names))
		for _, n := range names {
			entries = append(entries, AdapterEntry{Type: n})
		}
		return entries, nil
	}
	// Structured form: [{...}, ...]
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("adapters: expected a list of strings or objects: %w", err)
	}
	entries := make([]AdapterEntry, 0, len(items))
	for i, item := range items {
		e, err := parseAdapterEntry(i, item)
		if err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, nil
}

// adapterEntryFields are the only keys allowed inside an adapter object.
var adapterEntryFields = map[string]bool{
	"type":           true,
	"name":           true,
	"base_url":       true,
	"api_key_env":    true,
	"token_env":      true,
	"attach_command": true, // hermesgw: путь к CLI Hermes (этап 3, задача 3.3)
}

// tunnelFields are the only keys allowed inside the "tunnel" object.
var tunnelFields = map[string]bool{
	"enabled":     true,
	"bin_path":    true,
	"local_port":  true,
	"beacon_port": true,
	"protocol":    true,
}

// parseTunnel decodes the raw "tunnel" value. A missing or null section is
// valid: the tunnel stays disabled (phase-3 default). Unknown fields are
// rejected like elsewhere in this file.
func parseTunnel(raw json.RawMessage) (TunnelConfig, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return TunnelConfig{}, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return TunnelConfig{}, fmt.Errorf("tunnel: expected an object: %w", err)
	}
	for k := range fields {
		if !tunnelFields[k] {
			return TunnelConfig{}, fmt.Errorf("tunnel: unknown field %q (allowed: enabled, bin_path, local_port, beacon_port, protocol)", k)
		}
	}
	var tc TunnelConfig
	if err := json.Unmarshal(raw, &tc); err != nil {
		return TunnelConfig{}, fmt.Errorf("tunnel: %w", err)
	}
	return tc, nil
}

func parseAdapterEntry(idx int, raw json.RawMessage) (AdapterEntry, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return AdapterEntry{}, fmt.Errorf("adapters[%d]: expected an object: %w", idx, err)
	}
	for k := range fields {
		if !adapterEntryFields[k] {
			return AdapterEntry{}, fmt.Errorf("adapters[%d]: unknown field %q (allowed: type, name, base_url, api_key_env, token_env, attach_command)", idx, k)
		}
	}
	var e AdapterEntry
	if err := json.Unmarshal(raw, &e); err != nil {
		return AdapterEntry{}, fmt.Errorf("adapters[%d]: %w", idx, err)
	}
	return e, nil
}

// secretFieldFrags mark keys that must never hold a value in the config.
var secretFieldFrags = []string{"token", "key", "secret", "password", "passwd", "credential", "authorization"}

// rejectSecretFields walks the whole config document and fails if any key
// looks like it carries a secret value. Keys ending in "_env" are allowed:
// they hold the NAME of an environment variable, not the secret. The error
// names the field but never echoes its value.
func rejectSecretFields(data []byte) error {
	var doc any
	if err := json.Unmarshal(data, &doc); err != nil {
		return err // reported by the caller as a normal parse error
	}
	return scanSecrets(doc, "")
}

func scanSecrets(node any, path string) error {
	switch n := node.(type) {
	case map[string]any:
		for k, v := range n {
			childPath := k
			if path != "" {
				childPath = path + "." + k
			}
			lk := strings.ToLower(k)
			if !strings.HasSuffix(lk, "_env") && containsSecretFrag(lk) {
				return fmt.Errorf("field %q must not contain a secret value; set the environment variable and reference it by name via an *_env field", childPath)
			}
			if err := scanSecrets(v, childPath); err != nil {
				return err
			}
		}
	case []any:
		for i, v := range n {
			childPath := fmt.Sprintf("%s[%d]", path, i)
			if err := scanSecrets(v, childPath); err != nil {
				return err
			}
		}
	}
	return nil
}

func containsSecretFrag(s string) bool {
	for _, frag := range secretFieldFrags {
		if strings.Contains(s, frag) {
			return true
		}
	}
	return false
}

func adapterTypeNames(entries []AdapterEntry) []string {
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Type)
	}
	return names
}

// Load reads the configuration from the data directory. If the directory or
// config.json does not exist, defaults are created and written to disk.
// The data directory is taken from --data-dir / HEARTH_DATA_DIR, else
// %APPDATA%\Hearth.
//
// After parsing, per-type defaults are applied (base_url, *_env) and
// environment overrides (HEARTH_HERMES_BASE_URL / HEARTH_OPENCLAW_BASE_URL)
// take precedence over base_url from the file. An empty or missing adapters
// list means the phase-1 default: a single mock adapter.
func Load() (*Config, error) {
	dir, err := dataDir()
	if err != nil {
		return nil, err
	}

	cfg := &Config{
		ListenAddr:      defaultListenAddr,
		AdminListenAddr: DefaultAdminListenAddr,
		DataDir:         dir,
		Adapters:        []string{AdapterTypeMock},
		Agents:          []AdapterEntry{{Type: AdapterTypeMock}},
	}

	path := filepath.Join(dir, configFileName)
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		if err := cfg.Save(); err != nil {
			return nil, err
		}
		return cfg, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	if err := json.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	// DataDir on disk may be stale; the resolved directory always wins.
	cfg.DataDir = dir
	if err := cfg.applyDefaults(); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return cfg, nil
}

// applyDefaults fills per-type defaults, applies environment overrides and
// validates adapter types. It is idempotent and safe to call on a manually
// constructed Config (e.g. in tests).
func (c *Config) applyDefaults() error {
	if len(c.Agents) == 0 {
		c.Agents = []AdapterEntry{{Type: AdapterTypeMock}}
	}
	for i := range c.Agents {
		e := &c.Agents[i]
		switch e.Type {
		case AdapterTypeMock:
			// no options
		case AdapterTypeHermes:
			if e.BaseURL == "" {
				e.BaseURL = defaultHermesBaseURL
			}
			if v := os.Getenv(envHermesBaseURL); v != "" {
				e.BaseURL = v
			}
			if e.APIKeyEnv == "" {
				e.APIKeyEnv = defaultHermesAPIKeyEnv
			}
		case AdapterTypeOpenClaw:
			if e.BaseURL == "" {
				e.BaseURL = defaultOpenClawBaseURL
			}
			if v := os.Getenv(envOpenClawBaseURL); v != "" {
				e.BaseURL = v
			}
			if e.TokenEnv == "" {
				e.TokenEnv = defaultOpenClawTokenEn
			}
		default:
			return fmt.Errorf("adapters[%d]: unknown adapter type %q (allowed: %s, %s, %s)",
				i, e.Type, AdapterTypeMock, AdapterTypeHermes, AdapterTypeOpenClaw)
		}
	}
	c.Adapters = adapterTypeNames(c.Agents)

	// admin_listen_addr (Hearth v1, этап 2, ТЗ «Безопасность»): админка,
	// мастер, код и QR — отдельный листенер на 127.0.0.1, в туннель не
	// попадает. Пустое значение — дефолт; не-loopback хост и повтор публичного
	// порта — ошибка (иначе админка утекла бы наружу).
	if c.AdminListenAddr == "" {
		c.AdminListenAddr = DefaultAdminListenAddr
	}
	adminHost, adminPortStr, err := net.SplitHostPort(c.AdminListenAddr)
	if err != nil {
		return fmt.Errorf("admin_listen_addr %q: %w", c.AdminListenAddr, err)
	}
	switch adminHost {
	case "127.0.0.1", "localhost", "::1":
	default:
		return fmt.Errorf("admin_listen_addr должен быть привязан к 127.0.0.1 (получен хост %q)", adminHost)
	}
	adminPort, err := strconv.Atoi(adminPortStr)
	if err != nil || adminPort < 1 || adminPort > 65535 {
		return fmt.Errorf("admin_listen_addr: некорректный порт %q", adminPortStr)
	}
	if pubPort, err := ListenPort(c.ListenAddr); err == nil && adminPort == pubPort {
		return fmt.Errorf("admin_listen_addr не может повторять публичный порт %d", adminPort)
	}

	// tunnel.local_port defaults to the daemon's listen port; the range is
	// validated even when the tunnel stays disabled so a bad config fails
	// early at Load instead of at tunnel start.
	if c.Tunnel.LocalPort == 0 {
		if port, err := ListenPort(c.ListenAddr); err == nil {
			c.Tunnel.LocalPort = port
		}
	}
	if c.Tunnel.LocalPort < 0 || c.Tunnel.LocalPort > 65535 {
		return fmt.Errorf("tunnel.local_port %d out of range (1-65535)", c.Tunnel.LocalPort)
	}

	// tunnel.beacon_port defaults to the fixed LAN beacon port; same policy
	// as local_port: validated even while the tunnel is disabled (task 4).
	if c.Tunnel.BeaconPort == 0 {
		c.Tunnel.BeaconPort = defaultBeaconPort
	}
	if c.Tunnel.BeaconPort < 1 || c.Tunnel.BeaconPort > 65535 {
		return fmt.Errorf("tunnel.beacon_port %d out of range (1-65535)", c.Tunnel.BeaconPort)
	}
	return nil
}

// ListenPort extracts the TCP port from a listen address such as
// "127.0.0.1:8787". It is used to default tunnel.local_port.
func ListenPort(addr string) (int, error) {
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return 0, fmt.Errorf("listen addr %q: %w", addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return 0, fmt.Errorf("listen addr %q: %w", addr, err)
	}
	if port < 1 || port > 65535 {
		return 0, fmt.Errorf("listen port %d out of range (1-65535)", port)
	}
	return port, nil
}

// Save writes the configuration as indented JSON, creating the data
// directory if needed.
func (c *Config) Save() error {
	if err := os.MkdirAll(c.DataDir, 0o755); err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return fmt.Errorf("encode config: %w", err)
	}
	path := filepath.Join(c.DataDir, configFileName)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

// dataDir resolves the data directory: HEARTH_DATA_DIR (set from the
// --data-dir flag), else %APPDATA%\Hearth.
func dataDir() (string, error) {
	if dir := os.Getenv("HEARTH_DATA_DIR"); dir != "" {
		return dir, nil
	}
	appData := os.Getenv("APPDATA")
	if appData == "" {
		return "", fmt.Errorf("cannot resolve data dir: set --data-dir or HEARTH_DATA_DIR (APPDATA is empty)")
	}
	return filepath.Join(appData, "Hearth"), nil
}
