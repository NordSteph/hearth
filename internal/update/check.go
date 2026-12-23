package update

import "fmt"

// Fetcher retrieves a URL's body. It is an interface so CheckAndUpdate can be
// tested without network access (the daemon injects a real HTTP fetcher; tests
// inject a stub).
type Fetcher interface {
	Fetch(url string) ([]byte, error)
}

// CheckAndUpdate compares the manifest at manifestURL against currentVersion.
// If the manifest advertises a newer version, it downloads the binary from the
// manifest's URL, verifies it (sha256 + ed25519 under pubKey), and replaces the
// file at exePath (keeping a .old backup for rollback). It reports whether an
// update was applied. A manifest that is not newer leaves the binary untouched
// and the binary is never downloaded.
func CheckAndUpdate(currentVersion, manifestURL string, f Fetcher, exePath, pubKey string) (bool, error) {
	data, err := f.Fetch(manifestURL)
	if err != nil {
		return false, fmt.Errorf("fetch manifest: %w", err)
	}
	m, err := ParseManifest(data)
	if err != nil {
		return false, err
	}
	if CompareVersions(m.Version, currentVersion) <= 0 {
		return false, nil // already up to date (or locally newer)
	}
	binary, err := f.Fetch(m.URL)
	if err != nil {
		return false, fmt.Errorf("fetch binary: %w", err)
	}
	if err := ApplyUpdate(binary, m, pubKey, exePath); err != nil {
		return false, err
	}
	return true, nil
}
