// Package update implements hearth's self-update: a signed manifest
// (manifest.json) describing a new release, ed25519+sha256 verification of the
// downloaded binary, and replacement of the running executable with a backup
// for rollback. The update feature is disabled unless a public key is embedded
// at build time (see PublicKey); the matching private key is held only by the
// maintainer and never enters the repository.
package update

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Manifest describes an available update. It is stored as manifest.json in a
// release and fetched by the daemon to decide whether to update.
type Manifest struct {
	Version   string `json:"version"`   // e.g. "1.2.3"
	URL       string `json:"url"`       // download URL of the new binary
	SHA256    string `json:"sha256"`    // hex sha256 of the new binary
	Signature string `json:"signature"` // base64 ed25519 signature over the binary bytes
}

// PublicKey is the hex-encoded ed25519 public key embedded at build time via
// -ldflags "-X github.com/NordSteph/hearth/internal/update.PublicKey=***
// Empty (the default) disables the update feature: VerifyBinary returns
// ErrDisabled. The private signing key is never part of the repository.
var PublicKey string

// ErrDisabled is returned when verification is attempted without an embedded
// public key, i.e. the build was not provisioned for self-update.
var ErrDisabled = errors.New("update: no public key embedded; update feature disabled")

// ParseManifest decodes manifest JSON into a Manifest, requiring version,
// sha256 and signature to be present.
func ParseManifest(data []byte) (Manifest, error) {
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return Manifest{}, fmt.Errorf("parse manifest: %w", err)
	}
	if m.Version == "" || m.SHA256 == "" || m.Signature == "" {
		return Manifest{}, errors.New("manifest: version, sha256 and signature are required")
	}
	return m, nil
}

// VerifyBinary checks that binary authenticates to manifest m under publicKey
// (hex ed25519). It first compares the sha256 digest (fast integrity check),
// then verifies the ed25519 signature over the binary bytes. An empty publicKey
// yields ErrDisabled (feature not provisioned).
func VerifyBinary(binary []byte, m Manifest, publicKey string) error {
	if publicKey == "" {
		return ErrDisabled
	}
	sum := sha256.Sum256(binary)
	if !strings.EqualFold(hex.EncodeToString(sum[:]), m.SHA256) {
		return errors.New("update: sha256 mismatch")
	}
	pub, err := hex.DecodeString(publicKey)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return errors.New("update: invalid public key")
	}
	sig, err := base64.StdEncoding.DecodeString(m.Signature)
	if err != nil {
		return errors.New("update: invalid signature encoding")
	}
	if !ed25519.Verify(ed25519.PublicKey(pub), binary, sig) {
		return errors.New("update: signature verification failed")
	}
	return nil
}

// CompareVersions compares two dotted version strings (an optional leading
// "v" is ignored). Numeric segments compare numerically, so 1.10.0 > 1.9.0;
// missing trailing segments are treated as 0. Returns >0 if a>b, <0 if a<b,
// 0 if equal.
func CompareVersions(a, b string) int {
	as := strings.Split(strings.TrimPrefix(a, "v"), ".")
	bs := strings.Split(strings.TrimPrefix(b, "v"), ".")
	n := len(as)
	if len(bs) > n {
		n = len(bs)
	}
	for i := 0; i < n; i++ {
		av, bv := "0", "0"
		if i < len(as) {
			av = as[i]
		}
		if i < len(bs) {
			bv = bs[i]
		}
		an, aerr := strconv.Atoi(av)
		bn, berr := strconv.Atoi(bv)
		if aerr == nil && berr == nil {
			if an != bn {
				if an > bn {
					return 1
				}
				return -1
			}
			continue
		}
		if av != bv {
			if av > bv {
				return 1
			}
			return -1
		}
	}
	return 0
}

// ApplyUpdate verifies binary against manifest m under publicKey, then replaces
// the file at exePath. The previous file is preserved as exePath+".old" for
// rollback. If writing the new binary fails, the backup is restored so the
// original executable remains in place. Verification happens before any change
// to disk, so a failed verification leaves exePath untouched.
func ApplyUpdate(binary []byte, m Manifest, publicKey, exePath string) error {
	if err := VerifyBinary(binary, m, publicKey); err != nil {
		return err
	}
	backup := exePath + ".old"
	// Remove any stale backup from a previous run.
	_ = os.Remove(backup)
	// Back up the current binary (rename keeps it available for rollback).
	if err := os.Rename(exePath, backup); err != nil {
		return fmt.Errorf("backup current binary: %w", err)
	}
	// Write the new binary into place.
	if err := os.WriteFile(exePath, binary, 0o755); err != nil {
		// Roll back: restore the backup.
		if rerr := os.Rename(backup, exePath); rerr != nil {
			return fmt.Errorf("write new binary: %w (rollback also failed: %v)", err, rerr)
		}
		return fmt.Errorf("write new binary: %w (rolled back)", err)
	}
	return nil
}
