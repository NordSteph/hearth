package pairing

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NordSteph/hearth/internal/store"
)

const testAlphabet = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"

func newTestService(t *testing.T) (*Service, *store.Store) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "hearth.db")
	s, err := store.New(path)
	if err != nil {
		t.Fatalf("store.New(%s): %v", path, err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return New(s), s
}

// pairOwner pairs an owner device and returns its token and Device.
func pairOwner(t *testing.T, svc *Service, name string) (string, Device) {
	t.Helper()
	code, _, err := svc.NewCode(store.RoleOwner, name)
	if err != nil {
		t.Fatalf("NewCode(owner): %v", err)
	}
	token, dev, err := svc.Pair(code, name)
	if err != nil {
		t.Fatalf("Pair(owner): %v", err)
	}
	return token, dev
}

// pairDevice pairs a device via a fresh code and returns its token and Device.
func pairDevice(t *testing.T, svc *Service, name string) (string, Device) {
	t.Helper()
	code, _, err := svc.NewCode(store.RoleDevice, name)
	if err != nil {
		t.Fatalf("NewCode(device): %v", err)
	}
	token, dev, err := svc.Pair(code, name)
	if err != nil {
		t.Fatalf("Pair(device): %v", err)
	}
	return token, dev
}

func TestNewCode_Format(t *testing.T) {
	svc, _ := newTestService(t)

	code, expiresAt, err := svc.NewCode(store.RoleDevice, "kitchen tablet")
	if err != nil {
		t.Fatalf("NewCode: %v", err)
	}
	if len(code) != 8 {
		t.Errorf("len(code) = %d, want 8", len(code))
	}
	for _, r := range code {
		if !strings.ContainsRune(testAlphabet, r) {
			t.Errorf("code %q contains %q outside alphabet %s", code, r, testAlphabet)
		}
	}
	if !expiresAt.After(time.Now()) {
		t.Errorf("expiresAt = %v, want future", expiresAt)
	}

	if _, _, err := svc.NewCode("admin", "x"); err == nil {
		t.Error("NewCode(invalid purpose) error = nil, want error")
	}
}

func TestPairOwnerFlow(t *testing.T) {
	svc, _ := newTestService(t)

	code, _, err := svc.NewCode(store.RoleOwner, "frida laptop")
	if err != nil {
		t.Fatalf("NewCode(owner): %v", err)
	}
	token, dev, err := svc.Pair(code, "frida laptop")
	if err != nil {
		t.Fatalf("Pair: %v", err)
	}
	if token == "" {
		t.Fatal("token = empty, want non-empty")
	}
	if len(token) != 43 { // 32 bytes base64url, no padding
		t.Errorf("len(token) = %d, want 43", len(token))
	}
	if dev.Role != store.RoleOwner {
		t.Errorf("role = %q, want owner", dev.Role)
	}
	if dev.ID == "" || dev.Name != "frida laptop" {
		t.Errorf("device = %+v, want non-empty ID and name %q", dev, "frida laptop")
	}

	got, err := svc.Authenticate(token)
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if got.ID != dev.ID || got.Role != store.RoleOwner {
		t.Errorf("Authenticate = %+v, want %+v", got, dev)
	}
}

func TestPairDeviceFlow(t *testing.T) {
	svc, _ := newTestService(t)

	_, owner := pairOwner(t, svc, "frida laptop")
	token, dev := pairDevice(t, svc, "kitchen tablet")
	if dev.Role != store.RoleDevice {
		t.Errorf("role = %q, want device", dev.Role)
	}
	if dev.ID == owner.ID {
		t.Error("device ID equals owner ID, want distinct")
	}

	got, err := svc.Authenticate(token)
	if err != nil {
		t.Fatalf("Authenticate(device): %v", err)
	}
	if got.ID != dev.ID || got.Role != store.RoleDevice {
		t.Errorf("Authenticate = %+v, want %+v", got, dev)
	}
}

func TestPairCodeOneTimeAndExpiry(t *testing.T) {
	svc, st := newTestService(t)

	code, _, err := svc.NewCode(store.RoleDevice, "kitchen tablet")
	if err != nil {
		t.Fatalf("NewCode: %v", err)
	}
	if _, _, err := svc.Pair(code, "kitchen tablet"); err != nil {
		t.Fatalf("Pair(first): %v", err)
	}
	if _, _, err := svc.Pair(code, "kitchen tablet"); !errors.Is(err, store.ErrPairCodeUsed) {
		t.Errorf("Pair(second) error = %v, want ErrPairCodeUsed", err)
	}

	// Expired code: insert one directly with a known plaintext code.
	const plain = "EXPIRED"
	sum := sha256.Sum256([]byte(plain))
	if err := st.CreatePairCode(hex.EncodeToString(sum[:]), store.RoleDevice, "old tablet", -time.Second); err != nil {
		t.Fatalf("CreatePairCode(expired): %v", err)
	}
	if _, _, err := svc.Pair(plain, "old tablet"); !errors.Is(err, store.ErrPairCodeExpired) {
		t.Errorf("Pair(expired) error = %v, want ErrPairCodeExpired", err)
	}

	// Unknown code.
	if _, _, err := svc.Pair("ZZZZZZZZ", "ghost"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Pair(unknown) error = %v, want ErrNotFound", err)
	}
}

func TestAuthenticate_Revoked(t *testing.T) {
	svc, _ := newTestService(t)

	_, owner := pairOwner(t, svc, "frida laptop")
	devToken, dev := pairDevice(t, svc, "kitchen tablet")

	if _, err := svc.Authenticate("bogus-token"); !errors.Is(err, ErrUnknownToken) {
		t.Errorf("Authenticate(bogus) error = %v, want ErrUnknownToken", err)
	}

	if err := svc.Revoke(dev.ID, owner.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if _, err := svc.Authenticate(devToken); !errors.Is(err, ErrTokenRevoked) {
		t.Errorf("Authenticate(revoked) error = %v, want ErrTokenRevoked", err)
	}
}

func TestRevoke_Roles(t *testing.T) {
	svc, _ := newTestService(t)

	_, owner := pairOwner(t, svc, "frida laptop")
	_, dev1 := pairDevice(t, svc, "kitchen tablet")
	_, dev2 := pairDevice(t, svc, "bedroom speaker")

	// Device cannot revoke another device.
	if err := svc.Revoke(dev2.ID, dev1.ID); !errors.Is(err, ErrNotOwner) {
		t.Errorf("Revoke by device error = %v, want ErrNotOwner", err)
	}

	// Owner revokes a device: ok.
	if err := svc.Revoke(dev1.ID, owner.ID); err != nil {
		t.Errorf("Revoke by owner error = %v, want nil", err)
	}

	// Owner cannot revoke itself (or any owner).
	if err := svc.Revoke(owner.ID, owner.ID); !errors.Is(err, ErrOwnerProtected) {
		t.Errorf("Revoke(owner) error = %v, want ErrOwnerProtected", err)
	}

	// Unknown target.
	if err := svc.Revoke("no-such-device", owner.ID); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Revoke(unknown) error = %v, want ErrNotFound", err)
	}

	// Unknown caller is not the owner.
	if err := svc.Revoke(dev2.ID, "no-such-caller"); !errors.Is(err, ErrNotOwner) {
		t.Errorf("Revoke(unknown caller) error = %v, want ErrNotOwner", err)
	}
}
