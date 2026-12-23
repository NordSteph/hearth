// Package pairing implements device pairing for hearth: one-time pair
// codes, device registration with owner/device roles, token issuance and
// revocation. Only SHA-256 hashes of codes and tokens are persisted; the
// plaintext code is returned by NewCode and the plaintext token by Pair.
package pairing

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/NordSteph/hearth/internal/store"
)

// Sentinel errors returned by Service methods.
var (
	// ErrUnknownToken is returned by Authenticate for an unknown token.
	ErrUnknownToken = errors.New("pairing: unknown token")
	// ErrTokenRevoked is returned by Authenticate for a revoked device.
	ErrTokenRevoked = errors.New("pairing: token revoked")
	// ErrNotOwner is returned by Revoke when the caller is not an active
	// owner (unknown, revoked, or a device).
	ErrNotOwner = errors.New("pairing: caller is not the owner")
	// ErrOwnerProtected is returned by Revoke when the target is an owner;
	// owners cannot be revoked.
	ErrOwnerProtected = errors.New("pairing: owner cannot be revoked")
)

// Device is an alias for store.Device, returned by Pair and Authenticate.
type Device = store.Device

const (
	// codeAlphabet excludes ambiguous characters (I, L, O, 0, 1).
	codeAlphabet = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
	codeLength   = 8
	// codeTTL is how long a pair code stays valid. Hearth v1 этап 2 (ТЗ
	// «Безопасность»): не более 5 минут.
	codeTTL = 5 * time.Minute
)

// Service pairs devices against a store.
type Service struct {
	store *store.Store
}

// New returns a pairing Service backed by the given store.
func New(s *store.Store) *Service {
	return &Service{store: s}
}

// hash returns the SHA-256 hex digest used for persisting codes and tokens.
func hash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// randString returns n cryptographically random runes from codeAlphabet.
func randString(n int) (string, error) {
	max := big.NewInt(int64(len(codeAlphabet)))
	out := make([]byte, n)
	for i := range out {
		idx, err := rand.Int(rand.Reader, max)
		if err != nil {
			return "", fmt.Errorf("pairing: random: %w", err)
		}
		out[i] = codeAlphabet[idx.Int64()]
	}
	return string(out), nil
}

// newToken returns 32 random bytes encoded as unpadded base64url (43 chars).
func newToken() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("pairing: random token: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// newDeviceID returns a random 32-char hex device identifier.
func newDeviceID() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("pairing: random device id: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

// NewCode generates a one-time pair code for the given purpose ("owner" or
// "device") and stores its hash with a TTL. The plaintext code is returned
// only here; expiresAt is when the code stops being valid.
func (s *Service) NewCode(purpose, deviceName string) (code string, expiresAt time.Time, err error) {
	if purpose != store.RoleOwner && purpose != store.RoleDevice {
		return "", time.Time{}, fmt.Errorf("pairing: invalid purpose %q", purpose)
	}
	code, err = randString(codeLength)
	if err != nil {
		return "", time.Time{}, err
	}
	if err := s.store.CreatePairCode(hash(code), purpose, deviceName, codeTTL); err != nil {
		return "", time.Time{}, err
	}
	return code, time.Now().Add(codeTTL), nil
}

// Pair consumes a pair code and registers the device. The role comes from
// the code's purpose. deviceName may be empty, in which case the name
// stored with the code is used. The plaintext token (32 bytes, base64url)
// is returned only here; only its hash is persisted.
//
// Errors are propagated from the store: ErrNotFound (unknown code),
// ErrPairCodeExpired, ErrPairCodeUsed.
func (s *Service) Pair(code, deviceName string) (token string, device Device, err error) {
	pc, err := s.store.ConsumePairCode(hash(code))
	if err != nil {
		return "", Device{}, err
	}
	if deviceName == "" {
		deviceName = pc.DeviceName
	}
	token, err = newToken()
	if err != nil {
		return "", Device{}, err
	}
	id, err := newDeviceID()
	if err != nil {
		return "", Device{}, err
	}
	if err := s.store.CreateDevice(id, hash(token), pc.Purpose, deviceName); err != nil {
		return "", Device{}, err
	}
	return token, Device{ID: id, Role: pc.Purpose, Name: deviceName}, nil
}

// Authenticate resolves a device by its plaintext token. It returns
// ErrUnknownToken for an unknown token and ErrTokenRevoked for a revoked
// device.
func (s *Service) Authenticate(token string) (Device, error) {
	d, err := s.store.DeviceByTokenHash(hash(token))
	if errors.Is(err, store.ErrNotFound) {
		return Device{}, ErrUnknownToken
	}
	if err != nil {
		return Device{}, err
	}
	if d.RevokedAt != nil {
		return Device{}, ErrTokenRevoked
	}
	return d, nil
}

// Revoke revokes the device with the given ID. The caller (byDeviceID) must
// be an active owner device, otherwise ErrNotOwner is returned. Owners
// cannot be revoked: ErrOwnerProtected. An unknown target yields
// store.ErrNotFound; revoking an already revoked device also yields
// store.ErrNotFound.
func (s *Service) Revoke(deviceID, byDeviceID string) error {
	devices, err := s.store.ListDevices()
	if err != nil {
		return err
	}
	var caller, target *Device
	for i := range devices {
		if devices[i].ID == byDeviceID {
			caller = &devices[i]
		}
		if devices[i].ID == deviceID {
			target = &devices[i]
		}
	}
	if caller == nil || caller.Role != store.RoleOwner || caller.RevokedAt != nil {
		return ErrNotOwner
	}
	if target == nil {
		return store.ErrNotFound
	}
	if target.Role == store.RoleOwner {
		return ErrOwnerProtected
	}
	return s.store.RevokeDevice(deviceID)
}
