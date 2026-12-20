package tunnel

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Тесты файла состояния туннеля (фаза 3, задача 3): сохранение URL и PID
// процесса, чтобы демон после рестарта мог переподключиться к «осиротевшему»
// cloudflared и сохранить тот же trycloudflare-URL.

func TestState_SaveLoad_RoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tunnel.json")
	want := TunnelState{
		PID:       4242,
		URL:       "https://a-b-c.trycloudflare.com",
		StartedAt: time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC),
	}
	if err := saveState(path, want); err != nil {
		t.Fatalf("saveState: %v", err)
	}
	got, err := loadState(path)
	if err != nil {
		t.Fatalf("loadState: %v", err)
	}
	if got == nil {
		t.Fatal("loadState: nil state, want the saved state")
	}
	if got.PID != want.PID || got.URL != want.URL || !got.StartedAt.Equal(want.StartedAt) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestState_Load_MissingFile(t *testing.T) {
	got, err := loadState(filepath.Join(t.TempDir(), "nope.json"))
	if err != nil {
		t.Fatalf("loadState on missing file: %v", err)
	}
	if got != nil {
		t.Errorf("got %+v, want nil", got)
	}
}

func TestState_Load_CorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tunnel.json")
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := loadState(path)
	if err == nil {
		t.Fatal("loadState on corrupt file: want error")
	}
	if got != nil {
		t.Errorf("got %+v, want nil on corrupt file", got)
	}
}

func TestState_Save_Overwrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tunnel.json")
	if err := saveState(path, TunnelState{PID: 1, URL: "https://old.trycloudflare.com"}); err != nil {
		t.Fatal(err)
	}
	if err := saveState(path, TunnelState{PID: 2, URL: "https://new.trycloudflare.com"}); err != nil {
		t.Fatal(err)
	}
	got, err := loadState(path)
	if err != nil || got == nil || got.PID != 2 || got.URL != "https://new.trycloudflare.com" {
		t.Errorf("got %+v (err %v), want pid=2 with the new URL", got, err)
	}
}

func TestState_Save_NoTempLeftovers(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tunnel.json")
	if err := saveState(path, TunnelState{PID: 1, URL: "https://x.trycloudflare.com"}); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "tunnel.json" {
		t.Errorf("dir contents = %v, want only tunnel.json (no .tmp leftovers)", entries)
	}
}

func TestState_Delete(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tunnel.json")
	if err := saveState(path, TunnelState{PID: 1}); err != nil {
		t.Fatal(err)
	}
	if err := deleteState(path); err != nil {
		t.Fatalf("deleteState: %v", err)
	}
	// Повторное удаление отсутствующего файла — не ошибка.
	if err := deleteState(path); err != nil {
		t.Fatalf("deleteState on missing file: %v", err)
	}
	got, err := loadState(path)
	if err != nil || got != nil {
		t.Errorf("got %+v (err %v), want nil after delete", got, err)
	}
}
