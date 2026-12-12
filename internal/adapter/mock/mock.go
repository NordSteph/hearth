// Package mock provides an in-memory MockAgent for tests and local
// development. It echoes user text back in small chunks with a fixed
// interval, simulating a streaming LLM backend.
package mock

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/NordSteph/hearth/internal/adapter"
)

const (
	defaultChunkSize     = 5    // runes per chunk
	defaultChunkInterval = 20 * time.Millisecond
)

// MockAgent is a deterministic test agent: ID "mock", echoes
// "Вы сказали: <text>", streams replies in chunks of 5 runes every 20 ms.
type MockAgent struct {
	mu       sync.Mutex
	sessions map[string]adapter.SessionInfo
	order    []string
	counter  int
}

// NewMockAgent creates an empty mock agent.
func NewMockAgent() *MockAgent {
	return &MockAgent{sessions: make(map[string]adapter.SessionInfo)}
}

// New is a shorthand constructor for tests.
func New() *MockAgent { return NewMockAgent() }

// ID implements adapter.Agent.
func (m *MockAgent) ID() string { return "mock" }

// Name implements adapter.Agent.
func (m *MockAgent) Name() string { return "Mock Agent" }

// Status implements adapter.Agent; always "online".
func (m *MockAgent) Status(_ context.Context) (string, error) { return "online", nil }

// Chat implements adapter.Agent. An empty SessionID starts a new session
// (id from an internal counter). The reply is the echo "Вы сказали: <text>",
// streamed in chunks.
func (m *MockAgent) Chat(_ context.Context, req adapter.ChatRequest) (adapter.Stream, error) {
	m.mu.Lock()
	sid := req.SessionID
	if sid == "" {
		m.counter++
		sid = fmt.Sprintf("sess-%d", m.counter)
		title := req.Text
		if len([]rune(title)) > 40 {
			title = string([]rune(title)[:40])
		}
		m.sessions[sid] = adapter.SessionInfo{
			ID:        sid,
			Title:     title,
			UpdatedAt: time.Now(),
		}
		m.order = append(m.order, sid)
	} else if info, ok := m.sessions[sid]; ok {
		info.UpdatedAt = time.Now()
		m.sessions[sid] = info
	}
	m.mu.Unlock()

	return newChunkStream("Вы сказали: " + req.Text, defaultChunkSize, defaultChunkInterval), nil
}

// Sessions implements adapter.Agent; returns created sessions in creation
// order.
func (m *MockAgent) Sessions(_ context.Context) ([]adapter.SessionInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]adapter.SessionInfo, 0, len(m.order))
	for _, id := range m.order {
		out = append(out, m.sessions[id])
	}
	return out, nil
}

// chunkStream delivers text in fixed-size chunks on a fixed interval.
// The last chunk carries Done=true; the next Recv returns io.EOF.
type chunkStream struct {
	chunks   []adapter.Chunk
	idx      int
	closed   bool
	mu       sync.Mutex
	stop     chan struct{}
	stopOnce sync.Once
}

func newChunkStream(text string, chunkSize int, interval time.Duration) *chunkStream {
	runes := []rune(text)
	var chunks []adapter.Chunk
	for i := 0; i < len(runes); i += chunkSize {
		end := i + chunkSize
		if end > len(runes) {
			end = len(runes)
		}
		last := end == len(runes)
		chunks = append(chunks, adapter.Chunk{Text: string(runes[i:end]), Done: last})
	}
	if len(chunks) == 0 {
		chunks = append(chunks, adapter.Chunk{Done: true})
	}
	return &chunkStream{chunks: chunks, stop: make(chan struct{})}
}

func (s *chunkStream) Recv() (adapter.Chunk, error) {
	time.Sleep(defaultChunkInterval) // pace chunks like a real backend

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return adapter.Chunk{}, errors.New("mock: stream closed")
	}
	if s.idx >= len(s.chunks) {
		return adapter.Chunk{}, io.EOF
	}
	c := s.chunks[s.idx]
	s.idx++
	return c, nil
}

func (s *chunkStream) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.stopOnce.Do(func() { close(s.stop) })
	return nil
}