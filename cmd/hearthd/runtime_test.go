package main

import (
	"testing"

	"github.com/NordSteph/hearth/internal/config"
)

func TestTunnelRuntimeStartsOnceWhenEnabled(t *testing.T) {
	var calls int
	rt := &tunnelRuntime{
		cfg:     &config.Config{},
		starter: func() { calls++ },
	}
	rt.cfg.Tunnel.Enabled = true
	rt.EnsureStarted()
	rt.EnsureStarted()
	if calls != 1 {
		t.Fatalf("starter calls = %d, want 1 (idempotent start)", calls)
	}
}

func TestTunnelRuntimeDoesNotStartWhenDisabled(t *testing.T) {
	var calls int
	rt := &tunnelRuntime{
		cfg:     &config.Config{}, // Tunnel.Enabled по умолчанию false
		starter: func() { calls++ },
	}
	rt.EnsureStarted()
	if calls != 0 {
		t.Fatalf("starter calls = %d, want 0 when tunnel disabled", calls)
	}
}

func TestTunnelRuntimeStatusDisabledWithoutStart(t *testing.T) {
	rt := &tunnelRuntime{}
	st := rt.Status()
	if st.Status != "disabled" {
		t.Fatalf("status = %q, want disabled", st.Status)
	}
}
