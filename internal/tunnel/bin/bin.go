// Package bin downloads and caches the pinned cloudflared binary for the
// tunnel feature (phase 3). The release tag and SHA256 are pinned in the
// source so the daemon never runs an unverified binary: the download is
// verified against the pinned hash and cached atomically in the data dir.
//
// Provenance of the pin (see task-2-report.md): the tag comes from the
// GitHub releases API; upstream does not publish a separate checksums
// asset, so the SHA256 of the Windows amd64 asset is taken from the
// checksum block in the release body and pinned here.
package bin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

// Pinned release identifiers. Upgrading means changing these constants and
// re-verifying against the release body; nothing else in the codebase needs
// to change.
const (
	// PinnedTag is the cloudflared release tag Hearth pins.
	PinnedTag = "2026.12.2"
	// PinnedSHA256 is the SHA256 of the Windows amd64 asset of PinnedTag
	// (from the checksum block of the release body; upstream publishes no
	// separate checksums asset).
	PinnedSHA256 = "6957105acaf646bd45a85f651057bde93738a7124dc41d6324f8abfe530a7264"
	// AssetName is the release asset name for Windows amd64.
	AssetName = "cloudflared-windows-amd64.exe"
	// ExeName is the cached file name inside the cache directory.
	ExeName = "cloudflared.exe"
	// DefaultBaseURL is the GitHub releases download base URL.
	DefaultBaseURL = "https://github.com/cloudflare/cloudflared/releases/download"
)

// Downloader ensures the pinned cloudflared binary exists in Dir and is
// verified. Tests point BaseURL at an httptest server; the zero value is
// usable for production against the real GitHub releases.
type Downloader struct {
	// Dir is the cache directory (typically <data-dir>/bin); created on
	// demand.
	Dir string
	// BaseURL overrides the release download base (tests). Empty means
	// DefaultBaseURL.
	BaseURL string
	// HTTPClient overrides the HTTP client (tests). Empty means a client
	// with a generous download timeout.
	HTTPClient *http.Client
	// Tag and SHA256 override the pinned values (tests). Empty means
	// PinnedTag / PinnedSHA256.
	Tag    string
	SHA256 string
}

// Ensure returns the path to a verified cloudflared binary, downloading it
// into Dir when absent or when the cached file fails the pinned checksum.
// The download goes to a temporary file in Dir and is renamed atomically,
// so a crash never leaves a half-written executable behind. A cached file
// with a matching hash is reused without any network access.
func (d *Downloader) Ensure(ctx context.Context) (string, error) {
	if d.Dir == "" {
		return "", fmt.Errorf("bin: cache dir is not set")
	}
	tag, sum := d.Tag, d.SHA256
	if tag == "" {
		tag = PinnedTag
	}
	if sum == "" {
		sum = PinnedSHA256
	}
	if err := os.MkdirAll(d.Dir, 0o755); err != nil {
		return "", fmt.Errorf("bin: create cache dir: %w", err)
	}
	dest := filepath.Join(d.Dir, ExeName)

	// Fast path: a valid cached binary is reused as-is.
	if data, err := os.ReadFile(dest); err == nil && sha256Of(data) == sum {
		return dest, nil
	}

	base := d.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	url := fmt.Sprintf("%s/%s/%s", base, tag, AssetName)

	client := d.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Minute}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", fmt.Errorf("bin: download %s: %w", url, err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("bin: download %s: %w", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("bin: download %s: HTTP %d", url, resp.StatusCode)
	}

	tmp, err := os.CreateTemp(d.Dir, ExeName+".*.tmp")
	if err != nil {
		return "", fmt.Errorf("bin: create temp file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(tmp, h), resp.Body); err != nil {
		_ = tmp.Close()
		return "", fmt.Errorf("bin: download %s: %w", url, err)
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("bin: write temp file: %w", err)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != sum {
		return "", fmt.Errorf("bin: checksum mismatch for %s %s: got %s, want %s", tag, AssetName, got, sum)
	}
	if err := os.Chmod(tmpName, 0o755); err != nil {
		return "", fmt.Errorf("bin: chmod: %w", err)
	}
	if err := os.Rename(tmpName, dest); err != nil {
		return "", fmt.Errorf("bin: rename: %w", err)
	}
	cleanup = false
	return dest, nil
}

func sha256Of(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}