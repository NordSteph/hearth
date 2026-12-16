// Package adapter defines the transport-agnostic interface between the
// daemon and external agent backends (Telegram, CLI, mock, ...).
package adapter

import (
	"context"
	"time"
)

// Chunk is one piece of an agent's reply. Done optionally marks the final
// chunk; the universal end-of-reply signal is the io.EOF returned by
// Stream.Recv — consumers must treat EOF as terminal even when an adapter
// never sets Done.
type Chunk struct {
	Text string
	Done bool
}

// Stream is a pull-based response stream. Recv blocks until the next chunk
// is available and returns io.EOF when the reply is exhausted. Close
// releases resources; after Close, Recv must return an error.
type Stream interface {
	Recv() (Chunk, error)
	Close() error
}

// ChatRequest is an inbound message for an agent.
type ChatRequest struct {
	SessionID string // empty => agent should start a new session
	Text      string
}

// SessionInfo describes a conversation session known to an agent.
type SessionInfo struct {
	ID        string
	Title     string
	UpdatedAt time.Time
}

// Agent is a single agent backend. Implementations must be safe for
// concurrent use.
type Agent interface {
	ID() string
	Name() string
	// Status returns "online", "offline" or "auth_error".
	Status(ctx context.Context) (string, error)
	Chat(ctx context.Context, req ChatRequest) (Stream, error)
	Sessions(ctx context.Context) ([]SessionInfo, error)
}
