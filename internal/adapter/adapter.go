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

// Message is one transcript entry for agents that keep the conversation
// history on their own side (Hearth v1, stage 3). CreatedAt may be the
// zero time when the agent does not provide a timestamp.
type Message struct {
	Role      string
	Text      string
	CreatedAt time.Time
}

// SessionCreator is implemented by agents that mint their own session ids.
// The hub then stores under the agent-issued id as well, because Hearth v1
// allows only identifiers issued by the agent itself.
type SessionCreator interface {
	// CreateSession asks the agent to start a new session and returns the
	// agent-issued session id. title may be empty.
	CreateSession(ctx context.Context, title string) (string, error)
}

// HistoryAgent is implemented by agents whose transcript lives on the
// agent side (Hearth v1, stage 3: the history source is the agent, not the
// Hearth store). History returns messages oldest first; limit <= 0 means
// all messages, limit > 0 the most recent ones.
type HistoryAgent interface {
	History(ctx context.Context, sessionID string, limit int) ([]Message, error)
}
