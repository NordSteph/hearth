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
// never sets Done. Control is non-nil for gateway control events (approval
// or clarify prompts, Hearth v1 stage 5); such chunks carry no text.
type Chunk struct {
	Text    string
	Done    bool
	Control *ControlEvent
}

// ControlEvent is an approval or clarification prompt published by the
// agent gateway during a turn (Hearth v1, stage 5). Kind is one of
// "approval.request", "approval.settled", "clarify.request",
// "clarify.settled". Generation is the gateway's execution_generation and
// must be echoed back when responding to a request.
type ControlEvent struct {
	Kind        string
	PromptID    string
	Generation  int
	Command     string   // approval.request: the command awaiting approval
	Description string   // approval.request: human-readable description
	Question    string   // clarify.request: the agent's question
	Choices     []string // approval.request: allowed choices; clarify.request: offered options
	MultiSelect bool     // clarify.request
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

// TaskControl is implemented by agents that support runtime control of a
// running task (Hearth v1, stage 5): stopping the turn, and answering
// approval / clarify prompts the agent published mid-turn. Generation is
// the execution_generation carried by the corresponding ControlEvent.
type TaskControl interface {
	// InterruptTask stops the running turn of the session, if any.
	InterruptTask(ctx context.Context, sessionID string) error
	// RespondApproval answers a pending approval prompt with one of the
	// choices published in the approval.request event.
	RespondApproval(ctx context.Context, sessionID string, generation int, promptID, choice string) error
	// RespondClarify answers a pending clarify prompt with a text answer.
	RespondClarify(ctx context.Context, sessionID string, generation int, promptID, answer string) error
}
