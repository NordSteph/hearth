package bin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// testPayload — подставное содержимое «бинарника»: тесты не качают и не
// запускают настоящий cloudflared, только проверяют логику downloader'а.
const testPayload = "fake-cloudflared-binary-payload"

func testPayloadHash() string {
	sum := sha256.Sum256([]byte(testPayload))
	return hex.EncodeToString(sum[:])
}

// newTestServer отдаёт подставной бинарник по пути /<PinnedTag>/<AssetName>,
// требует, чтобы запрос пришёл именно по запиненному пути, и считает hits.
func newTestServer(t *testing.T, status int, body []byte) (*httptest.Server, *int) {
	t.Helper()
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		if r.URL.Path != "/"+PinnedTag+"/"+AssetName {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"Not Found"}`))
			return
		}
		if status != http.StatusOK {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"message":"error"}`))
			return
		}
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func TestPinnedConstants(t *testing.T) {
	if PinnedTag == "" {
		t.Error("PinnedTag must not be empty")
	}
	if len(PinnedSHA256) != 64 {
		t.Errorf("PinnedSHA256 must be a hex sha256 (64 chars), got %d", len(PinnedSHA256))
	}
	if _, err := hex.DecodeString(PinnedSHA256); err != nil {
		t.Errorf("PinnedSHA256 is not valid hex: %v", err)
	}
	if AssetName == "" || !strings.HasSuffix(AssetName, ".exe") {
		t.Errorf("AssetName %q must be a .exe asset name", AssetName)
	}
	if ExeName == "" || !strings.HasSuffix(ExeName, ".exe") {
		t.Errorf("ExeName %q must be a .exe file name", ExeName)
	}
	if !strings.Contains(DefaultBaseURL, "github.com") {
		t.Errorf("DefaultBaseURL %q must point at github releases", DefaultBaseURL)
	}
}

func TestEnsure_DownloadsVerifiesAndCaches(t *testing.T) {
	srv, hits := newTestServer(t, http.StatusOK, []byte(testPayload))
	dir := t.TempDir()
	d := &Downloader{Dir: dir, BaseURL: srv.URL, SHA256: testPayloadHash()}

	path, err := d.Ensure(context.Background())
	if err != nil {
		t.Fatalf("Ensure: %v", err)
	}
	if want := filepath.Join(dir, ExeName); path != want {
		t.Errorf("Ensure path = %q, want %q", path, want)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read cached binary: %v", err)
	}
	if string(data) != testPayload {
		t.Errorf("cached content = %q, want %q", data, testPayload)
	}
	if *hits != 1 {
		t.Errorf("first Ensure made %d requests, want 1", *hits)
	}

	// Второй вызов: кэш валиден — сети быть не должно.
	path2, err := d.Ensure(context.Background())
	if err != nil {
		t.Fatalf("second Ensure: %v", err)
	}
	if path2 != path {
		t.Errorf("second Ensure path = %q, want %q", path2, path)
	}
	if *hits != 1 {
		t.Errorf("cached Ensure made another request (hits=%d), want 1", *hits)
	}
}

func TestEnsure_CorruptedCacheIsRedownloaded(t *testing.T) {
	srv, hits := newTestServer(t, http.StatusOK, []byte(testPayload))
	dir := t.TempDir()
	// Битый кэш: файл есть, но содержимое другое.
	if err := os.WriteFile(filepath.Join(dir, ExeName), []byte("corrupted"), 0o755); err != nil {
		t.Fatalf("seed corrupted cache: %v", err)
	}
	d := &Downloader{Dir: dir, BaseURL: srv.URL, SHA256: testPayloadHash()}

	path, err := d.Ensure(context.Background())
	if err != nil {
		t.Fatalf("Ensure: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read cached binary: %v", err)
	}
	if string(data) != testPayload {
		t.Errorf("after re-download content = %q, want %q", data, testPayload)
	}
	if *hits != 1 {
		t.Errorf("hits = %d, want 1 (one re-download)", *hits)
	}
}

func TestEnsure_ChecksumMismatchFails(t *testing.T) {
	// Сервер отдаёт не те байты, а константа ждёт хеш testPayload.
	srv, _ := newTestServer(t, http.StatusOK, []byte("different-bytes"))
	dir := t.TempDir()
	d := &Downloader{Dir: dir, BaseURL: srv.URL, SHA256: testPayloadHash()}

	_, err := d.Ensure(context.Background())
	if err == nil {
		t.Fatal("Ensure must fail on checksum mismatch")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "checksum") {
		t.Errorf("error must mention checksum, got: %v", err)
	}
	// Битый файл в кэш не кладём и временных файлов не оставляем.
	if _, err := os.Stat(filepath.Join(dir, ExeName)); !os.IsNotExist(err) {
		t.Errorf("corrupted binary must not be cached (stat err: %v)", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), ".tmp") {
			t.Errorf("temp file left behind: %s", e.Name())
		}
	}
}

func TestEnsure_JSONErrorBodyIsNotCached(t *testing.T) {
	// 200 + JSON-тело ошибки (типичный ответ GitHub вместо ассета):
	// хеш не совпадёт, в кэш ничего не должно попасть.
	srv, _ := newTestServer(t, http.StatusOK, []byte(`{"message":"Not Found"}`))
	dir := t.TempDir()
	d := &Downloader{Dir: dir, BaseURL: srv.URL, SHA256: testPayloadHash()}

	if _, err := d.Ensure(context.Background()); err == nil {
		t.Fatal("Ensure must fail on JSON error body (checksum mismatch)")
	}
	if _, err := os.Stat(filepath.Join(dir, ExeName)); !os.IsNotExist(err) {
		t.Errorf("JSON error body must not be cached (stat err: %v)", err)
	}
}

func TestEnsure_HTTPErrorSurfaces(t *testing.T) {
	srv, _ := newTestServer(t, http.StatusNotFound, nil)
	dir := t.TempDir()
	d := &Downloader{Dir: dir, BaseURL: srv.URL, SHA256: testPayloadHash()}

	_, err := d.Ensure(context.Background())
	if err == nil {
		t.Fatal("Ensure must fail on HTTP 404")
	}
	if !strings.Contains(err.Error(), "404") {
		t.Errorf("error must mention the HTTP status, got: %v", err)
	}
}

func TestEnsure_NetworkErrorSurfaces(t *testing.T) {
	srv, _ := newTestServer(t, http.StatusOK, []byte(testPayload))
	url := srv.URL
	srv.Close() // сервер закрыт — соединение будет отклонено
	dir := t.TempDir()
	d := &Downloader{Dir: dir, BaseURL: url, SHA256: testPayloadHash()}

	_, err := d.Ensure(context.Background())
	if err == nil {
		t.Fatal("Ensure must fail when the network is unreachable")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "download") {
		t.Errorf("error must mention download, got: %v", err)
	}
}

func TestEnsure_ContextCancelled(t *testing.T) {
	srv, _ := newTestServer(t, http.StatusOK, []byte(testPayload))
	dir := t.TempDir()
	d := &Downloader{Dir: dir, BaseURL: srv.URL, SHA256: testPayloadHash()}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := d.Ensure(ctx); err == nil {
		t.Fatal("Ensure must fail on a cancelled context")
	}
}

func TestEnsure_MissingDir(t *testing.T) {
	d := &Downloader{BaseURL: "http://127.0.0.1:1", SHA256: testPayloadHash()}
	if _, err := d.Ensure(context.Background()); err == nil {
		t.Fatal("Ensure must fail when the cache dir is not set")
	}
}