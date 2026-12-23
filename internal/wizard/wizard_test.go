package wizard

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestLoadMissingFileReturnsZeroState(t *testing.T) {
	dir := t.TempDir()
	st, err := Load(dir)
	if err != nil {
		t.Fatalf("Load on missing file: %v", err)
	}
	if st.Completed || st.TunnelConsent || st.CompletedAt != "" {
		t.Fatalf("expected zero state, got %+v", st)
	}
}

func TestSaveLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	in := State{Completed: true, TunnelConsent: true, CompletedAt: "2026-12-23T10:00:00Z"}
	if err := in.Save(dir); err != nil {
		t.Fatalf("Save: %v", err)
	}
	// Файл лежит именно под wizard.json в каталоге данных.
	if _, err := os.Stat(filepath.Join(dir, FileName)); err != nil {
		t.Fatalf("wizard.json missing: %v", err)
	}
	out, err := Load(dir)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if out != in {
		t.Fatalf("round trip mismatch: got %+v, want %+v", out, in)
	}
}

func TestLoadCorruptFileReturnsError(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, FileName), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(dir); err == nil {
		t.Fatal("expected error for corrupt wizard.json")
	}
}

func TestSaveCreatesDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "data")
	st := State{TunnelConsent: true}
	if err := st.Save(dir); err != nil {
		t.Fatalf("Save into missing dir: %v", err)
	}
	out, err := Load(dir)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !out.TunnelConsent {
		t.Fatalf("state lost: %+v", out)
	}
}

func TestStateJSONShape(t *testing.T) {
	// Контракт полей JSON (мастер-страница и API на них опираются).
	data, err := json.Marshal(State{Completed: true})
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	if _, ok := m["completed"]; !ok {
		t.Error("missing field completed")
	}
	if _, ok := m["tunnel_consent"]; !ok {
		t.Error("missing field tunnel_consent")
	}
	if _, ok := m["completed_at"]; ok {
		t.Error("completed_at must be omitted when empty")
	}
}
