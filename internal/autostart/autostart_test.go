package autostart

import (
	"strings"
	"testing"
)

// memBackend — in-memory Backend для тестов логики Manager.
type memBackend struct {
	values map[string]string
}

func newMem() *memBackend { return &memBackend{values: map[string]string{}} }

func (b *memBackend) SetValue(name, data string) error { b.values[name] = data; return nil }
func (b *memBackend) DeleteValue(name string) error    { delete(b.values, name); return nil }
func (b *memBackend) Value(name string) (string, bool, error) {
	v, ok := b.values[name]
	return v, ok, nil
}

func TestInstallWritesRunValue(t *testing.T) {
	b := newMem()
	m := NewManager(b)
	const exe = `C:\Program Files\Hearth\hearthd.exe`
	if err := m.Install(exe); err != nil {
		t.Fatalf("install: %v", err)
	}
	got, ok := b.values[ValueName]
	if !ok {
		t.Fatalf("Run value %q not set", ValueName)
	}
	if !strings.Contains(got, "hearthd.exe") {
		t.Errorf("value %q does not reference the exe", got)
	}
}

func TestInstallEmptyPathErrors(t *testing.T) {
	m := NewManager(newMem())
	if err := m.Install(""); err == nil {
		t.Fatal("expected error for empty exe path")
	}
}

func TestUninstallRemovesValue(t *testing.T) {
	b := newMem()
	m := NewManager(b)
	if err := m.Install(`C:\hearthd.exe`); err != nil {
		t.Fatalf("install: %v", err)
	}
	if err := m.Uninstall(); err != nil {
		t.Fatalf("uninstall: %v", err)
	}
	if _, ok := b.values[ValueName]; ok {
		t.Error("Run value still present after uninstall")
	}
}

func TestInstalledReportsPresenceAndMatch(t *testing.T) {
	b := newMem()
	m := NewManager(b)

	present, matches, err := m.Installed(`C:\hearthd.exe`)
	if err != nil {
		t.Fatalf("installed: %v", err)
	}
	if present {
		t.Error("must not be present before install")
	}
	if matches {
		t.Error("must not match before install")
	}

	if err := m.Install(`C:\hearthd.exe`); err != nil {
		t.Fatalf("install: %v", err)
	}
	present, matches, err = m.Installed(`C:\hearthd.exe`)
	if err != nil {
		t.Fatalf("installed: %v", err)
	}
	if !present {
		t.Error("must be present after install")
	}
	if !matches {
		t.Error("must match the installed path")
	}

	// Другой путь — не совпадает.
	_, matches, _ = m.Installed(`C:\other.exe`)
	if matches {
		t.Error("must not match a different path")
	}
}

// fakeRunner — CommandRunner, записывающий вызовы для проверки аргументов reg.exe.
type fakeRunner struct {
	calls [][]string
	out   string
	err   error
}

func (f *fakeRunner) Run(name string, args ...string) (string, error) {
	call := append([]string{name}, args...)
	f.calls = append(f.calls, call)
	return f.out, f.err
}

func TestRegBackendSetValueArgs(t *testing.T) {
	fr := &fakeRunner{}
	b := regBackend{runner: fr}
	const exe = `C:\Program Files\Hearth\hearthd.exe`
	if err := b.SetValue(ValueName, exe); err != nil {
		t.Fatalf("SetValue: %v", err)
	}
	if len(fr.calls) != 1 {
		t.Fatalf("expected 1 call, got %d", len(fr.calls))
	}
	joined := strings.Join(fr.calls[0], " ")
	if !strings.Contains(joined, "add") || !strings.Contains(joined, "HKCU") {
		t.Errorf("expected reg add HKCU call, got %q", joined)
	}
	if !strings.Contains(joined, "/v") || !strings.Contains(joined, ValueName) {
		t.Errorf("expected /v %s, got %q", ValueName, joined)
	}
	if !strings.Contains(joined, "REG_SZ") || !strings.Contains(joined, "hearthd.exe") {
		t.Errorf("expected REG_SZ + exe data, got %q", joined)
	}
}

func TestRegBackendValueParsesQueryOutput(t *testing.T) {
	fr := &fakeRunner{
		out: "\r\nHKEY_CURRENT_USER\\Software\\Microsoft\\Windows\\CurrentVersion\\Run\r\n" +
			"    Hearth    REG_SZ    C:\\Program Files\\Hearth\\hearthd.exe\r\n",
	}
	b := regBackend{runner: fr}
	data, ok, err := b.Value(ValueName)
	if err != nil {
		t.Fatalf("Value: %v", err)
	}
	if !ok {
		t.Fatal("expected value present")
	}
	if !strings.Contains(data, "hearthd.exe") {
		t.Errorf("parsed data %q lacks exe path", data)
	}
}

func TestRegBackendValueAbsentOnError(t *testing.T) {
	fr := &fakeRunner{err: errFake} // reg query exit != 0 → значение отсутствует
	b := regBackend{runner: fr}
	_, ok, err := b.Value(ValueName)
	if err != nil {
		t.Fatalf("Value must not surface absence as error: %v", err)
	}
	if ok {
		t.Error("expected absent")
	}
}

var errFake = &fakeErr{}

type fakeErr struct{}

func (e *fakeErr) Error() string { return "fake reg error" }
