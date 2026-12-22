package hermes

// SSE (Server-Sent Events) parsing and stream plumbing for the Hermes chat
// endpoint. The parser is tolerant: event types may arrive via the `event:`
// field or inside the JSON data payload (`type`/`event` keys).

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/NordSteph/hearth/internal/adapter"
)

// sseDoneMarker terminates the stream when received as the whole data payload.
const sseDoneMarker = "[DONE]"

// errStreamClosed is returned by Stream.Recv after an explicit Close.
var errStreamClosed = errors.New("hermes: stream closed")

// sseParser parses a Server-Sent Events stream.
type sseParser struct {
	r *bufio.Reader
}

func newSSEParser(r io.Reader) *sseParser {
	return &sseParser{r: bufio.NewReader(r)}
}

// ReadEvent reads the next event from the stream. eventType may be empty
// (when the server does not send an `event:` field); data is the joined
// payload of all `data:` lines. io.EOF signals the end of the stream,
// including an explicit `data: [DONE]` marker. Comment lines (`:` prefix)
// and blank separators without pending data are skipped. A final event
// not terminated by a blank line is still returned before io.EOF.
func (p *sseParser) ReadEvent() (string, []byte, error) {
	var (
		ev       string
		buf      []byte
		haveData bool
	)
	for {
		line, rerr := p.r.ReadString('\n')
		eof := rerr == io.EOF
		if rerr != nil && !eof {
			return "", nil, rerr
		}
		if line != "" {
			line = strings.TrimRight(line, "\r\n")
			if !strings.HasPrefix(line, ":") { // skip comments/keep-alives
				field, value, _ := strings.Cut(line, ":")
				value = strings.TrimPrefix(value, " ") // one leading space per SSE spec
				switch field {
				case "event":
					ev = value
				case "data":
					if haveData {
						buf = append(buf, '\n')
					}
					buf = append(buf, value...)
					haveData = true
				}
				// `id`, `retry` and unknown fields are ignored.
			}
		}
		// Blank line = event boundary; EOF flushes a pending final event.
		if line == "" || eof {
			if haveData || ev != "" {
				if strings.TrimSpace(string(buf)) == sseDoneMarker {
					return "", nil, io.EOF
				}
				return ev, buf, nil
			}
			if eof {
				return "", nil, io.EOF
			}
			// Blank separator with nothing pending: keep reading.
		}
	}
}

// resolveEventType returns the effective event type: the SSE `event:` field
// when present, otherwise the `type`/`event` key inside the JSON payload.
func resolveEventType(eventType string, data []byte) string {
	if eventType != "" {
		return eventType
	}
	var m map[string]any
	if json.Unmarshal(data, &m) == nil {
		if t, ok := m["type"].(string); ok && t != "" {
			return t
		}
		if t, ok := m["event"].(string); ok && t != "" {
			return t
		}
	}
	return ""
}

// extractText pulls the delta text from a JSON payload (`text` then `delta`).
func extractText(data []byte) string {
	var m map[string]any
	if json.Unmarshal(data, &m) != nil {
		return ""
	}
	for _, key := range []string{"text", "delta"} {
		if s, ok := m[key].(string); ok && s != "" {
			return s
		}
	}
	return ""
}

// extractMessage pulls an error message from a JSON payload (`message`
// then `error`).
func extractMessage(data []byte) string {
	var m map[string]any
	if json.Unmarshal(data, &m) != nil {
		return ""
	}
	for _, key := range []string{"message", "error"} {
		if s, ok := m[key].(string); ok && s != "" {
			return s
		}
	}
	return ""
}

// streamItem is one value pushed by the pump goroutine into the channel.
type streamItem struct {
	chunk adapter.Chunk
	err   error
}

// sseStream adapts an SSE response body to adapter.Stream. A pump goroutine
// reads events and pushes deltas; terminal events (run.completed, [DONE],
// stream EOF) end the stream with io.EOF, run.failed/run.cancelled end it
// with an error carrying the event message.
type sseStream struct {
	ch      chan streamItem
	ctx     context.Context
	cancel  context.CancelFunc
	closeCh chan struct{}
	once    sync.Once
}

func newSSEStream(ctx context.Context, cancel context.CancelFunc, body io.ReadCloser) *sseStream {
	s := &sseStream{
		ch:      make(chan streamItem),
		ctx:     ctx,
		cancel:  cancel,
		closeCh: make(chan struct{}),
	}
	go s.pump(body)
	return s
}

// pump reads the SSE body until the stream ends; it owns closing the body.
func (s *sseStream) pump(body io.ReadCloser) {
	defer body.Close()
	defer close(s.ch)

	p := newSSEParser(body)
	for {
		eventType, data, err := p.ReadEvent()
		if err != nil {
			if !errors.Is(err, io.EOF) && s.ctx.Err() == nil {
				s.send(streamItem{err: fmt.Errorf("hermes: chat: read stream: %w", err)})
			}
			return
		}
		switch resolveEventType(eventType, data) {
		case "assistant.delta":
			if text := extractText(data); text != "" {
				if !s.send(streamItem{chunk: adapter.Chunk{Text: text}}) {
					return
				}
			}
		case "run.completed":
			return // stream ends with io.EOF
		case "run.failed":
			msg := extractMessage(data)
			if msg == "" {
				msg = "unknown error"
			}
			s.send(streamItem{err: fmt.Errorf("hermes: chat: run failed: %s", msg)})
			return
		case "run.cancelled":
			msg := extractMessage(data)
			if msg == "" {
				msg = "cancelled"
			}
			s.send(streamItem{err: fmt.Errorf("hermes: chat: run cancelled: %s", msg)})
			return
		default:
			// tool.*, assistant.commentary and unknown events: ignored.
		}
	}
}

// send pushes an item to the consumer, unblocking on ctx cancellation or
// explicit Close. It reports whether the item was delivered.
func (s *sseStream) send(it streamItem) bool {
	select {
	case s.ch <- it:
		return true
	case <-s.ctx.Done():
		return false
	case <-s.closeCh:
		return false
	}
}

// Recv blocks until the next chunk arrives. Precedence: explicit Close,
// then context cancellation, then the channel. After the stream ends
// normally Recv returns io.EOF; after Close it returns an error.
func (s *sseStream) Recv() (adapter.Chunk, error) {
	select {
	case <-s.closeCh:
		return adapter.Chunk{}, errStreamClosed
	default:
	}
	select {
	case <-s.ctx.Done():
		return adapter.Chunk{}, s.ctx.Err()
	default:
	}
	select {
	case it, ok := <-s.ch:
		if !ok {
			return adapter.Chunk{}, io.EOF
		}
		if it.err != nil {
			return adapter.Chunk{}, it.err
		}
		return it.chunk, nil
	case <-s.ctx.Done():
		return adapter.Chunk{}, s.ctx.Err()
	case <-s.closeCh:
		return adapter.Chunk{}, errStreamClosed
	}
}

// Close cancels the underlying request and unblocks Recv. It is idempotent.
func (s *sseStream) Close() error {
	s.cancel()
	s.once.Do(func() { close(s.closeCh) })
	return nil
}