// Package store provides the SQLite-backed persistence layer for hearth:
// devices, pair codes, sessions and messages.
package store

import (
	"database/sql"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

// Sentinel errors returned by Store methods.
var (
	// ErrNotFound is returned when the requested row does not exist.
	ErrNotFound = errors.New("store: not found")
	// ErrPairCodeExpired is returned when consuming an expired pair code.
	ErrPairCodeExpired = errors.New("store: pair code expired")
	// ErrPairCodeUsed is returned when consuming an already used pair code.
	ErrPairCodeUsed = errors.New("store: pair code already used")
)

// Device roles accepted by CreateDevice.
const (
	RoleOwner  = "owner"
	RoleDevice = "device"
)

// Device is a registered client (owner laptop or paired device).
type Device struct {
	ID        string
	Role      string
	Name      string
	RevokedAt *time.Time
}

// PairCode is the payload revealed when a pair code is consumed.
type PairCode struct {
	Purpose    string
	DeviceName string
}

// Session is a conversation between an agent and a device.
type Session struct {
	ID        string
	AgentID   string
	DeviceID  string
	Title     string
	CreatedAt time.Time
}

// Message is one entry in a session transcript.
type Message struct {
	ID        int64
	SessionID string
	Role      string
	Text      string
	CreatedAt time.Time
}

// Store wraps a single open SQLite connection.
type Store struct {
	db *sql.DB
}

const schema = `
CREATE TABLE IF NOT EXISTS devices (
	id         TEXT PRIMARY KEY,
	token_hash TEXT NOT NULL UNIQUE,
	role       TEXT NOT NULL,
	name       TEXT NOT NULL,
	revoked_at INTEGER
);
CREATE TABLE IF NOT EXISTS pair_codes (
	code_hash   TEXT PRIMARY KEY,
	purpose     TEXT NOT NULL,
	device_name TEXT NOT NULL,
	expires_at  INTEGER NOT NULL,
	used_at     INTEGER
);
CREATE TABLE IF NOT EXISTS sessions (
	id         TEXT PRIMARY KEY,
	agent_id   TEXT NOT NULL,
	device_id  TEXT NOT NULL,
	title      TEXT NOT NULL,
	created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	session_id TEXT NOT NULL,
	role       TEXT NOT NULL,
	text       TEXT NOT NULL,
	created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_agent ON sessions(agent_id);
CREATE INDEX IF NOT EXISTS idx_messages_session ON messages(session_id);
`

// New opens (creating if needed) the database at path, enables WAL and
// applies the schema migration.
func New(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if _, err := db.Exec(`PRAGMA journal_mode=WAL`); err != nil {
		db.Close()
		return nil, fmt.Errorf("enable WAL: %w", err)
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return &Store{db: db}, nil
}

// Close closes the underlying database connection.
func (s *Store) Close() error {
	return s.db.Close()
}

func toTimePtr(nanos sql.NullInt64) *time.Time {
	if !nanos.Valid {
		return nil
	}
	ts := time.Unix(0, nanos.Int64).UTC()
	return &ts
}

func toTime(nanos int64) time.Time {
	return time.Unix(0, nanos).UTC()
}

// CreateDevice registers a device or the owner. role must be "owner" or
// "device".
func (s *Store) CreateDevice(id, tokenHash, role, name string) error {
	if role != RoleOwner && role != RoleDevice {
		return fmt.Errorf("store: invalid device role %q", role)
	}
	_, err := s.db.Exec(
		`INSERT INTO devices (id, token_hash, role, name) VALUES (?, ?, ?, ?)`,
		id, tokenHash, role, name)
	if err != nil {
		return fmt.Errorf("create device: %w", err)
	}
	return nil
}

// DeviceByTokenHash looks a device up by its token hash.
func (s *Store) DeviceByTokenHash(hash string) (Device, error) {
	var (
		d       Device
		revoked sql.NullInt64
	)
	err := s.db.QueryRow(
		`SELECT id, role, name, revoked_at FROM devices WHERE token_hash = ?`, hash,
	).Scan(&d.ID, &d.Role, &d.Name, &revoked)
	if errors.Is(err, sql.ErrNoRows) {
		return Device{}, ErrNotFound
	}
	if err != nil {
		return Device{}, fmt.Errorf("device by token hash: %w", err)
	}
	d.RevokedAt = toTimePtr(revoked)
	return d, nil
}

// ListDevices returns all registered devices.
func (s *Store) ListDevices() ([]Device, error) {
	rows, err := s.db.Query(`SELECT id, role, name, revoked_at FROM devices ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("list devices: %w", err)
	}
	defer rows.Close()

	var devices []Device
	for rows.Next() {
		var (
			d       Device
			revoked sql.NullInt64
		)
		if err := rows.Scan(&d.ID, &d.Role, &d.Name, &revoked); err != nil {
			return nil, fmt.Errorf("list devices: %w", err)
		}
		d.RevokedAt = toTimePtr(revoked)
		devices = append(devices, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list devices: %w", err)
	}
	return devices, nil
}

// RevokeDevice marks a device as revoked.
func (s *Store) RevokeDevice(id string) error {
	res, err := s.db.Exec(
		`UPDATE devices SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL`,
		time.Now().UnixNano(), id)
	if err != nil {
		return fmt.Errorf("revoke device: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("revoke device: %w", err)
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// CreatePairCode stores a hashed pairing code valid for ttl.
func (s *Store) CreatePairCode(codeHash, purpose, deviceName string, ttl time.Duration) error {
	expires := time.Now().Add(ttl).UnixNano()
	_, err := s.db.Exec(
		`INSERT INTO pair_codes (code_hash, purpose, device_name, expires_at) VALUES (?, ?, ?, ?)`,
		codeHash, purpose, deviceName, expires)
	if err != nil {
		return fmt.Errorf("create pair code: %w", err)
	}
	return nil
}

// ConsumePairCode atomically consumes a pair code and returns its payload.
// Consumption is a single conditional UPDATE guarded by used_at IS NULL, so
// concurrent consumers can never both succeed. It returns ErrNotFound,
// ErrPairCodeExpired or ErrPairCodeUsed.
func (s *Store) ConsumePairCode(codeHash string) (PairCode, error) {
	now := time.Now().UnixNano()
	res, err := s.db.Exec(
		`UPDATE pair_codes SET used_at = ? WHERE code_hash = ? AND used_at IS NULL`,
		now, codeHash)
	if err != nil {
		return PairCode{}, fmt.Errorf("consume pair code: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return PairCode{}, fmt.Errorf("consume pair code: %w", err)
	}
	if n == 0 {
		// Nothing consumed: distinguish "unknown code" from "already used".
		var one int
		err := s.db.QueryRow(`SELECT 1 FROM pair_codes WHERE code_hash = ?`, codeHash).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return PairCode{}, ErrNotFound
		}
		if err != nil {
			return PairCode{}, fmt.Errorf("consume pair code: %w", err)
		}
		return PairCode{}, ErrPairCodeUsed
	}

	var (
		pc      PairCode
		expires int64
	)
	err = s.db.QueryRow(
		`SELECT purpose, device_name, expires_at FROM pair_codes WHERE code_hash = ?`,
		codeHash,
	).Scan(&pc.Purpose, &pc.DeviceName, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		// Unreachable: the row was just updated by this call.
		return PairCode{}, ErrNotFound
	}
	if err != nil {
		return PairCode{}, fmt.Errorf("consume pair code: %w", err)
	}
	if expires < now {
		return PairCode{}, ErrPairCodeExpired
	}
	return pc, nil
}

// CreateSession registers a new session.
func (s *Store) CreateSession(id, agentID, deviceID, title string) error {
	_, err := s.db.Exec(
		`INSERT INTO sessions (id, agent_id, device_id, title, created_at) VALUES (?, ?, ?, ?, ?)`,
		id, agentID, deviceID, title, time.Now().UnixNano())
	if err != nil {
		return fmt.Errorf("create session: %w", err)
	}
	return nil
}

// ListSessions returns sessions of an agent, oldest first.
func (s *Store) ListSessions(agentID string) ([]Session, error) {
	rows, err := s.db.Query(
		`SELECT id, agent_id, device_id, title, created_at FROM sessions WHERE agent_id = ? ORDER BY created_at, id`,
		agentID)
	if err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	defer rows.Close()

	var sessions []Session
	for rows.Next() {
		var (
			sess Session
			nano int64
		)
		if err := rows.Scan(&sess.ID, &sess.AgentID, &sess.DeviceID, &sess.Title, &nano); err != nil {
			return nil, fmt.Errorf("list sessions: %w", err)
		}
		sess.CreatedAt = toTime(nano)
		sessions = append(sessions, sess)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	return sessions, nil
}

// AddMessage appends a message to a session. It returns ErrNotFound if the
// session does not exist.
func (s *Store) AddMessage(sessionID, role, text string) error {
	var exists int
	err := s.db.QueryRow(`SELECT 1 FROM sessions WHERE id = ?`, sessionID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("add message: %w", err)
	}
	_, err = s.db.Exec(
		`INSERT INTO messages (session_id, role, text, created_at) VALUES (?, ?, ?, ?)`,
		sessionID, role, text, time.Now().UnixNano())
	if err != nil {
		return fmt.Errorf("add message: %w", err)
	}
	return nil
}

// ListMessages returns up to limit messages of a session in chronological
// order (limit <= 0 means all). With a positive limit the most recent
// messages are returned, still oldest first.
func (s *Store) ListMessages(sessionID string, limit int) ([]Message, error) {
	query := `SELECT id, session_id, role, text, created_at FROM messages WHERE session_id = ? ORDER BY id`
	args := []any{sessionID}
	if limit > 0 {
		// Most recent `limit` messages, still oldest first.
		query = `SELECT id, session_id, role, text, created_at FROM (
			SELECT id, session_id, role, text, created_at FROM messages
			WHERE session_id = ? ORDER BY id DESC LIMIT ?
		) ORDER BY id`
		args = append(args, limit)
	}
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("list messages: %w", err)
	}
	defer rows.Close()

	var msgs []Message
	for rows.Next() {
		var (
			m    Message
			nano int64
		)
		if err := rows.Scan(&m.ID, &m.SessionID, &m.Role, &m.Text, &nano); err != nil {
			return nil, fmt.Errorf("list messages: %w", err)
		}
		m.CreatedAt = toTime(nano)
		msgs = append(msgs, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list messages: %w", err)
	}
	return msgs, nil
}
