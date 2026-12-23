package update

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// fakeFetcher serves canned manifest/binary bodies by URL and records fetches.
type fakeFetcher struct {
	bodies  map[string][]byte
	errs    map[string]error
	fetched []string
}

func (f *fakeFetcher) Fetch(url string) ([]byte, error) {
	f.fetched = append(f.fetched, url)
	if err, ok := f.errs[url]; ok {
		return nil, err
	}
	if b, ok := f.bodies[url]; ok {
		return b, nil
	}
	return nil, errors.New("not found: " + url)
}

func manifestJSON(t *testing.T, m Manifest) []byte {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestCheckAndUpdateAlreadyUpToDate(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(nil)
	newBinary := []byte("v2 binary")
	m := signManifest(t, priv, newBinary, "1.0.0", "https://example.com/hearthd.exe")

	f := &fakeFetcher{bodies: map[string][]byte{
		"https://example.com/manifest.json": manifestJSON(t, m),
		"https://example.com/hearthd.exe":   newBinary,
	}}
	dir := t.TempDir()
	exe := filepath.Join(dir, "hearthd.exe")
	os.WriteFile(exe, []byte("current"), 0o755)

	// Current version equals manifest version → no update, binary NOT fetched.
	updated, err := CheckAndUpdate("1.0.0", "https://example.com/manifest.json", f, exe, "")
	if err != nil {
		t.Fatalf("CheckAndUpdate: %v", err)
	}
	if updated {
		t.Error("expected updated=false when already up to date")
	}
	for _, u := range f.fetched {
		if u == "https://example.com/hearthd.exe" {
			t.Error("binary should not be fetched when up to date")
		}
	}
}

func TestCheckAndUpdateAppliesNewer(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(nil)
	newBinary := []byte("v2 binary contents")
	m := signManifest(t, priv, newBinary, "2.0.0", "https://example.com/hearthd.exe")

	f := &fakeFetcher{bodies: map[string][]byte{
		"https://example.com/manifest.json": manifestJSON(t, m),
		"https://example.com/hearthd.exe":   newBinary,
	}}
	dir := t.TempDir()
	exe := filepath.Join(dir, "hearthd.exe")
	os.WriteFile(exe, []byte("v1 old"), 0o755)

	updated, err := CheckAndUpdate("1.0.0", "https://example.com/manifest.json", f, exe, hex.EncodeToString(pub))
	if err != nil {
		t.Fatalf("CheckAndUpdate: %v", err)
	}
	if !updated {
		t.Fatal("expected updated=true")
	}
	got, _ := os.ReadFile(exe)
	if string(got) != string(newBinary) {
		t.Errorf("exe = %q, want %q", got, newBinary)
	}
	// manifest + binary both fetched.
	if len(f.fetched) != 2 {
		t.Errorf("fetched %v, want manifest+binary", f.fetched)
	}
}

func TestCheckAndUpdateManifestFetchError(t *testing.T) {
	f := &fakeFetcher{errs: map[string]error{
		"https://example.com/manifest.json": errors.New("network down"),
	}}
	dir := t.TempDir()
	exe := filepath.Join(dir, "hearthd.exe")
	os.WriteFile(exe, []byte("current"), 0o755)

	updated, err := CheckAndUpdate("1.0.0", "https://example.com/manifest.json", f, exe, "")
	if err == nil {
		t.Fatal("expected manifest fetch error")
	}
	if updated {
		t.Error("expected updated=false on error")
	}
}

func TestCheckAndUpdateRejectsOlderManifest(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(nil)
	newBinary := []byte("old binary")
	m := signManifest(t, priv, newBinary, "0.9.0", "https://example.com/hearthd.exe")

	f := &fakeFetcher{bodies: map[string][]byte{
		"https://example.com/manifest.json": manifestJSON(t, m),
	}}
	dir := t.TempDir()
	exe := filepath.Join(dir, "hearthd.exe")
	os.WriteFile(exe, []byte("current 1.0.0"), 0o755)

	// Manifest older than current → no update, binary never fetched.
	updated, err := CheckAndUpdate("1.0.0", "https://example.com/manifest.json", f, exe, "")
	if err != nil {
		t.Fatalf("CheckAndUpdate: %v", err)
	}
	if updated {
		t.Error("expected updated=false for older manifest")
	}
	for _, u := range f.fetched {
		if u == "https://example.com/hearthd.exe" {
			t.Error("binary should not be fetched when not updating")
		}
	}
}
