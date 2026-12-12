// Package config loads and saves the hearthd configuration.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

const (
	defaultListenAddr = "127.0.0.1:8787"
	configFileName    = "config.json"
)

// Config is the on-disk hearthd configuration.
type Config struct {
	ListenAddr string   `json:"listen_addr"`
	DataDir    string   `json:"data_dir"`
	Adapters   []string `json:"adapters"`
}

// Load reads the configuration from the data directory. If the directory or
// config.json does not exist, defaults are created and written to disk.
// The data directory is taken from --data-dir / HEARTH_DATA_DIR, else
// %APPDATA%\Hearth.
func Load() (*Config, error) {
	dir, err := dataDir()
	if err != nil {
		return nil, err
	}

	cfg := &Config{
		ListenAddr: defaultListenAddr,
		DataDir:    dir,
		Adapters:   []string{"mock"},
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
	return cfg, nil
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
