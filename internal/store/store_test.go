package store

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "hearth.db")
	s, err := New(path)
	if err != nil {
		t.Fatalf("New(%s): %v", path, err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return s
}

func TestDevice_CreateLookupRevoke(t *testing.T) {
	s := newTestStore(t)

	if err := s.CreateDevice("dev-1", "hash-dev-1", "device", "kitchen tablet"); err != nil {
		t.Fatalf("CreateDevice: %v", err)
	}
	if err := s.CreateDevice("owner-1", "hash-owner-1", "owner", "frida laptop"); err != nil {
		t.Fatalf("CreateDevice(owner): %v", err)
	}

	d, err := s.DeviceByTokenHash("hash-dev-1")
	if err != nil {
		t.Fatalf("DeviceByTokenHash: %v", err)
	}
	if d.ID != "dev-1" || d.Role != "device" || d.Name != "kitchen tablet" {
		t.Errorf("device = %+v, want id=dev-1 role=device name=kitchen tablet", d)
	}
	if d.RevokedAt != nil {
		t.Errorf("RevokedAt = %v, want nil before revoke", d.RevokedAt)
	}

	if _, err := s.DeviceByTokenHash("hash-missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("DeviceByTokenHash(missing) error = %v, want ErrNotFound", err)
	}

	devices, err := s.ListDevices()
	if err != nil {
		t.Fatalf("ListDevices: %v", err)
	}
	if len(devices) != 2 {
		t.Errorf("ListDevices len = %d, want 2", len(devices))
	}

	if err := s.RevokeDevice("dev-1"); err != nil {
		t.Fatalf("RevokeDevice: %v", err)
	}
	d, err = s.DeviceByTokenHash("hash-dev-1")
	if err != nil {
		t.Fatalf("DeviceByTokenHash after revoke: %v", err)
	}
	if d.RevokedAt == nil {
		t.Fatal("RevokedAt = nil after revoke, want non-nil")
	}

	if err := s.RevokeDevice("dev-missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("RevokeDevice(missing) error = %v, want ErrNotFound", err)
	}
}

func TestPairCode_ExpireAndReuse(t *testing.T) {
	s := newTestStore(t)

	if err := s.CreatePairCode("hash-expired", "pair", "old tablet", -1*time.Second); err != nil {
		t.Fatalf("CreatePairCode(expired): %v", err)
	}
	if _, err := s.ConsumePairCode("hash-expired"); !errors.Is(err, ErrPairCodeExpired) {
		t.Errorf("ConsumePairCode(expired) error = %v, want ErrPairCodeExpired", err)
	}
	if _, err := s.ConsumePairCode("hash-expired"); !errors.Is(err, ErrPairCodeUsed) {
		t.Errorf("ConsumePairCode(expired, again) error = %v, want ErrPairCodeUsed", err)
	}

	if err := s.CreatePairCode("hash-valid", "pair", "kitchen tablet", time.Hour); err != nil {
		t.Fatalf("CreatePairCode(valid): %v", err)
	}
	pc, err := s.ConsumePairCode("hash-valid")
	if err != nil {
		t.Fatalf("ConsumePairCode(valid): %v", err)
	}
	if pc.Purpose != "pair" || pc.DeviceName != "kitchen tablet" {
		t.Errorf("PairCode = %+v, want purpose=pair deviceName=kitchen tablet", pc)
	}
	if _, err := s.ConsumePairCode("hash-valid"); !errors.Is(err, ErrPairCodeUsed) {
		t.Errorf("ConsumePairCode(valid, again) error = %v, want ErrPairCodeUsed", err)
	}

	if _, err := s.ConsumePairCode("hash-missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("ConsumePairCode(missing) error = %v, want ErrNotFound", err)
	}
}

func TestPairCode_ConcurrentConsume(t *testing.T) {
	s := newTestStore(t)

	if err := s.CreatePairCode("hash-race", "pair", "kitchen tablet", time.Hour); err != nil {
		t.Fatalf("CreatePairCode: %v", err)
	}

	const consumers = 8
	results := make(chan error, consumers)
	var wg sync.WaitGroup
	for i := 0; i < consumers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.ConsumePairCode("hash-race")
			results <- err
		}()
	}
	wg.Wait()
	close(results)

	successes := 0
	for err := range results {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, ErrPairCodeUsed):
			// Expected for the losing consumers.
		default:
			t.Errorf("ConsumePairCode(concurrent) error = %v, want nil or ErrPairCodeUsed", err)
		}
	}
	if successes != 1 {
		t.Errorf("successful consumes = %d, want exactly 1", successes)
	}
}

func TestSession_MessageRoundTrip(t *testing.T) {
	s := newTestStore(t)

	if err := s.CreateSession("sess-1", "agent-1", "dev-1", "kitchen chat"); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	roles := []string{"user", "assistant", "user"}
	texts := []string{"hello", "how can I help?", "turn the lights on"}
	for i := range texts {
		if err := s.AddMessage("sess-1", roles[i], texts[i]); err != nil {
			t.Fatalf("AddMessage(%d): %v", i, err)
		}
	}

	msgs, err := s.ListMessages("sess-1", 0)
	if err != nil {
		t.Fatalf("ListMessages(all): %v", err)
	}
	if len(msgs) != 3 {
		t.Fatalf("ListMessages(all) len = %d, want 3", len(msgs))
	}
	for i, m := range msgs {
		if m.Role != roles[i] || m.Text != texts[i] {
			t.Errorf("message %d = (%q, %q), want (%q, %q)", i, m.Role, m.Text, roles[i], texts[i])
		}
		if m.SessionID != "sess-1" {
			t.Errorf("message %d session = %q, want sess-1", i, m.SessionID)
		}
	}

	limited, err := s.ListMessages("sess-1", 2)
	if err != nil {
		t.Fatalf("ListMessages(limit=2): %v", err)
	}
	if len(limited) != 2 {
		t.Fatalf("ListMessages(limit=2) len = %d, want 2", len(limited))
	}
	if limited[0].Text != texts[1] || limited[1].Text != texts[2] {
		t.Errorf("limited messages = %q, %q, want %q, %q", limited[0].Text, limited[1].Text, texts[1], texts[2])
	}

	sessions, err := s.ListSessions("agent-1")
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	if len(sessions) != 1 || sessions[0].ID != "sess-1" || sessions[0].Title != "kitchen chat" {
		t.Errorf("ListSessions(agent-1) = %+v, want one session sess-1", sessions)
	}
	empty, err := s.ListSessions("agent-other")
	if err != nil {
		t.Fatalf("ListSessions(agent-other): %v", err)
	}
	if len(empty) != 0 {
		t.Errorf("ListSessions(agent-other) len = %d, want 0", len(empty))
	}

	if err := s.AddMessage("sess-missing", "user", "orphan"); !errors.Is(err, ErrNotFound) {
		t.Errorf("AddMessage(missing session) error = %v, want ErrNotFound", err)
	}
}
