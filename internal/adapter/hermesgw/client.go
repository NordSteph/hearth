// Package hermesgw implements the Hearth agent adapter for the Hermes
// gateway WebSocket protocol (JSON-RPC 2.0 over websocket), replacing the
// old REST+SSE API-server adapter (Hearth v1, stage 3, spec §3).
//
// Connection discovery runs `hermes gateway attach --json`, which returns a
// one-shot ticket and an ephemeral ws:// URL (the port changes on every
// gateway restart, so discovery re-runs on every reconnect). The ticket is
// presented as the WS subprotocol "hermes-gateway-ticket.<ticket>" next to
// "hermes-gateway-v1". The ticket is a secret: it must never reach logs,
// reports or the repository.
package hermesgw

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	// DefaultSubprotocol is the gateway protocol identifier.
	DefaultSubprotocol = "hermes-gateway-v1"
	// ticketSubprotocolPrefix is prepended with the one-shot ticket to
	// authenticate the WebSocket upgrade.
	ticketSubprotocolPrefix = "hermes-gateway-ticket."
	// subBufferSize is how many gateway events one subscription buffers
	// before the subscription is failed (overflow).
	subBufferSize = 512
	// maxFrameSize bounds inbound frames. session.resume returns the full
	// transcript, which can be large.
	maxFrameSize = 8 << 20

	defaultRPCTimeout    = 30 * time.Second
	defaultDialTimeout   = 10 * time.Second
	defaultAttachTimeout = 30 * time.Second
)

// ErrClosed is returned by Client after Close.
var ErrClosed = errors.New("hermesgw: client closed")

// errStreamClosed means the subscription was closed or overflowed.
var errStreamClosed = errors.New("hermesgw: subscription closed")

// errConnLost means the gateway connection died mid-operation.
var errConnLost = errors.New("hermesgw: gateway connection lost")

// AttachInfo is the result of `hermes gateway attach --json`. Ticket is a
// one-use secret with a short TTL; never log it.
type AttachInfo struct {
	URL      string `json:"url"`
	Ticket   string `json:"ticket"`
	Protocol string `json:"protocol"`
}

// Attacher discovers gateway connection coordinates. Tests and the e2e
// suite inject fakes; production uses CLIAttacher.
type Attacher interface {
	Attach(ctx context.Context) (*AttachInfo, error)
}

// CLIAttacher runs the hermes CLI with `gateway attach --json`.
type CLIAttacher struct {
	// Command is the hermes executable (default "hermes", looked up in
	// PATH; hearthd may set an absolute path from config).
	Command string
	// Args overrides the argument list (default: gateway attach --json).
	Args []string
	// Timeout bounds one attach attempt (default 30s).
	Timeout time.Duration
}

// NewCLIAttacher returns a CLIAttacher for the given hermes executable.
func NewCLIAttacher(command string) *CLIAttacher {
	if strings.TrimSpace(command) == "" {
		command = "hermes"
	}
	return &CLIAttacher{
		Command: command,
		Args:    []string{"gateway", "attach", "--json"},
		Timeout: defaultAttachTimeout,
	}
}

// Attach implements Attacher.
func (a *CLIAttacher) Attach(ctx context.Context) (*AttachInfo, error) {
	timeout := a.Timeout
	if timeout <= 0 {
		timeout = defaultAttachTimeout
	}
	args := a.Args
	if len(args) == 0 {
		args = []string{"gateway", "attach", "--json"}
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, a.Command, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if i := strings.IndexByte(msg, '\n'); i > 0 {
			msg = msg[:i]
		}
		return nil, fmt.Errorf("hermesgw: %s gateway attach: %w: %s", a.Command, err, msg)
	}
	out := stdout.String()
	i := strings.IndexByte(out, '{')
	if i < 0 {
		return nil, errors.New("hermesgw: attach: no JSON object in output")
	}
	var info AttachInfo
	if err := json.NewDecoder(strings.NewReader(out[i:])).Decode(&info); err != nil {
		return nil, fmt.Errorf("hermesgw: attach: parse: %w", err)
	}
	if info.URL == "" || info.Ticket == "" {
		return nil, errors.New("hermesgw: attach: incomplete response (url or ticket missing)")
	}
	return &info, nil
}

// RPCError is a JSON-RPC error object from the gateway.
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *RPCError) Error() string {
	return fmt.Sprintf("hermesgw: rpc error %d: %s", e.Code, e.Message)
}

// asRPCError is errors.As specialised to *RPCError.
func asRPCError(err error, target **RPCError) bool { return errors.As(err, target) }

// GatewayEvent is one params object of a "method":"event" notification.
type GatewayEvent struct {
	Type        string          `json:"type"`
	SessionID   string          `json:"session_id"`
	AdmissionID string          `json:"admission_id"`
	Payload     json.RawMessage `json:"payload"`
}

type rpcResponse struct {
	Result json.RawMessage `json:"result"`
	Error  *RPCError       `json:"error"`
}

type incomingFrame struct {
	ID     *int            `json:"id"`
	Method string          `json:"method"`
	Result json.RawMessage `json:"result"`
	Error  *RPCError       `json:"error"`
	Params GatewayEvent    `json:"params"`
}

// ClientConfig configures NewClient.
type ClientConfig struct {
	// Attacher is required.
	Attacher Attacher
	// Dialer defaults to websocket.DefaultDialer.
	Dialer *websocket.Dialer
	// RPCTimeout bounds one request/response round (default 30s).
	RPCTimeout time.Duration
}

// Client is a reconnecting JSON-RPC client for the Hermes gateway. It is
// safe for concurrent use.
type Client struct {
	attacher   Attacher
	dialer     *websocket.Dialer
	rpcTimeout time.Duration

	mu     sync.Mutex
	conn   *liveConn
	closed bool
}

// NewClient validates cfg and returns a ready Client. No connection is
// made until the first Call or Subscribe.
func NewClient(cfg ClientConfig) (*Client, error) {
	if cfg.Attacher == nil {
		return nil, errors.New("hermesgw: Attacher is required")
	}
	if cfg.Dialer == nil {
		cfg.Dialer = websocket.DefaultDialer
	}
	if cfg.RPCTimeout <= 0 {
		cfg.RPCTimeout = defaultRPCTimeout
	}
	return &Client{attacher: cfg.Attacher, dialer: cfg.Dialer, rpcTimeout: cfg.RPCTimeout}, nil
}

// current returns the live connection, or nil when there is none (test hook).
func (c *Client) current() *liveConn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil && !c.conn.dead() {
		return c.conn
	}
	return nil
}

// ensure returns a live connection, re-attaching when the previous one is
// gone. The whole discovery+dial sequence holds c.mu, so concurrent callers
// serialize on one attach.
func (c *Client) ensure(ctx context.Context) (*liveConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	if c.conn != nil && !c.conn.dead() {
		return c.conn, nil
	}
	info, err := c.attacher.Attach(ctx)
	if err != nil {
		return nil, err
	}
	dialCtx, cancel := context.WithTimeout(ctx, defaultDialTimeout)
	defer cancel()
	// gorilla v1.5.3 takes subprotocols from the Dialer, not from the call,
	// so copy the dialer per connection (the ticket changes on every
	// re-attach and the dialer may be shared).
	dialer := *c.dialer
	dialer.Subprotocols = []string{DefaultSubprotocol, ticketSubprotocolPrefix + info.Ticket}
	ws, _, err := dialer.DialContext(dialCtx, info.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("hermesgw: dial: %w", err)
	}
	ws.SetReadLimit(maxFrameSize)
	lc := &liveConn{
		ws:         ws,
		rpcTimeout: c.rpcTimeout,
		pending:    make(map[int]chan rpcResponse),
		subs:       make(map[string][]*Subscription),
		done:       make(chan struct{}),
	}
	c.conn = lc
	go c.pump(lc)
	return lc, nil
}

// Call performs one JSON-RPC request and waits for its response.
func (c *Client) Call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	lc, err := c.ensure(ctx)
	if err != nil {
		return nil, err
	}
	return lc.call(ctx, method, params)
}

// Subscribe registers a client-side filter for gateway events of one
// session. The gateway pushes events to every attached connection; the
// adapter filters by session_id here. The caller must session.resume the
// session first if it expects the gateway to publish its events.
func (c *Client) Subscribe(ctx context.Context, sessionID string) (*Subscription, error) {
	lc, err := c.ensure(ctx)
	if err != nil {
		return nil, err
	}
	if sessionID == "" {
		return nil, errors.New("hermesgw: subscribe: empty session id")
	}
	sub := &Subscription{
		lc:        lc,
		sessionID: sessionID,
		ch:        make(chan GatewayEvent, subBufferSize),
		closed:    make(chan struct{}),
	}
	lc.mu.Lock()
	lc.subs[sessionID] = append(lc.subs[sessionID], sub)
	lc.mu.Unlock()
	return sub, nil
}

// Close shuts the client and its connection down. Further calls fail with
// ErrClosed.
func (c *Client) Close() error {
	c.mu.Lock()
	c.closed = true
	lc := c.conn
	c.conn = nil
	c.mu.Unlock()
	if lc != nil {
		lc.shutdown()
	}
	return nil
}

// liveConn is one WebSocket connection to the gateway.
type liveConn struct {
	ws         *websocket.Conn
	rpcTimeout time.Duration

	nextID  int
	callMu  sync.Mutex
	writeMu sync.Mutex

	mu           sync.Mutex
	pending      map[int]chan rpcResponse
	subs         map[string][]*Subscription
	done         chan struct{}
	shutdownOnce sync.Once
}

func (lc *liveConn) dead() bool {
	select {
	case <-lc.done:
		return true
	default:
		return false
	}
}

func (lc *liveConn) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	lc.callMu.Lock()
	lc.nextID++
	id := lc.nextID
	lc.callMu.Unlock()

	ch := make(chan rpcResponse, 1)
	lc.mu.Lock()
	if lc.dead() {
		lc.mu.Unlock()
		return nil, errConnLost
	}
	lc.pending[id] = ch
	lc.mu.Unlock()
	defer func() {
		lc.mu.Lock()
		delete(lc.pending, id)
		lc.mu.Unlock()
	}()

	frame := map[string]any{"jsonrpc": "2.0", "id": id, "method": method}
	if params != nil {
		frame["params"] = params
	}
	lc.writeMu.Lock()
	err := lc.ws.WriteJSON(frame)
	lc.writeMu.Unlock()
	if err != nil {
		return nil, fmt.Errorf("hermesgw: write %s: %w", method, err)
	}

	tctx, cancel := context.WithTimeout(ctx, lc.rpcTimeout)
	defer cancel()
	select {
	case resp := <-ch:
		if resp.Error != nil {
			return nil, resp.Error
		}
		return resp.Result, nil
	case <-tctx.Done():
		return nil, fmt.Errorf("hermesgw: %s: %w", method, tctx.Err())
	case <-lc.done:
		return nil, fmt.Errorf("hermesgw: %s: %w", method, errConnLost)
	}
}

// shutdown wakes every pending caller and subscription exactly once.
func (lc *liveConn) shutdown() {
	lc.shutdownOnce.Do(func() {
		close(lc.done)
		lc.mu.Lock()
		var subs []*Subscription
		for _, list := range lc.subs {
			subs = append(subs, list...)
		}
		lc.subs = make(map[string][]*Subscription)
		lc.mu.Unlock()
		for _, s := range subs {
			s.close()
		}
		_ = lc.ws.Close()
	})
}

// pump reads frames until the connection dies, dispatching responses and
// events.
func (c *Client) pump(lc *liveConn) {
	defer lc.shutdown()
	for {
		_, data, err := lc.ws.ReadMessage()
		if err != nil {
			return
		}
		var frame incomingFrame
		if err := json.Unmarshal(data, &frame); err != nil {
			continue // malformed frame: ignore
		}
		if frame.ID != nil {
			lc.mu.Lock()
			ch, ok := lc.pending[*frame.ID]
			lc.mu.Unlock()
			if ok {
				ch <- rpcResponse{Result: frame.Result, Error: frame.Error}
			}
			continue
		}
		if frame.Method == "event" {
			ev := frame.Params
			lc.mu.Lock()
			subs := append([]*Subscription(nil), lc.subs[ev.SessionID]...)
			lc.mu.Unlock()
			for _, s := range subs {
				s.deliver(ev)
			}
		}
	}
}

// Subscription is a client-side filter for one session's gateway events.
type Subscription struct {
	lc        *liveConn
	sessionID string
	ch        chan GatewayEvent
	closed    chan struct{}

	mu         sync.Mutex
	closedFlag bool
}

func (s *Subscription) deliver(ev GatewayEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closedFlag {
		return
	}
	select {
	case s.ch <- ev:
	default:
		// Overflow: fail the subscription instead of silently dropping
		// deltas — a chat stream with lost text is worse than an error.
		s.closedFlag = true
		close(s.closed)
		// Drain the buffer so a subsequent Next always reports
		// errStreamClosed instead of racing stale deltas against the
		// closed channel (Next's select would otherwise pick either).
		for {
			select {
			case <-s.ch:
			default:
				return
			}
		}
	}
}

func (s *Subscription) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closedFlag {
		return
	}
	s.closedFlag = true
	close(s.closed)
}

// Next returns the next event, blocking until one arrives, the
// subscription closes, or ctx is done.
func (s *Subscription) Next(ctx context.Context) (GatewayEvent, error) {
	select {
	case ev := <-s.ch:
		return ev, nil
	case <-s.closed:
		return GatewayEvent{}, errStreamClosed
	case <-ctx.Done():
		return GatewayEvent{}, ctx.Err()
	}
}

// Close removes the subscription and wakes its Next. Idempotent.
func (s *Subscription) Close() {
	s.close()
	lc := s.lc
	lc.mu.Lock()
	list := lc.subs[s.sessionID]
	for i, sub := range list {
		if sub == s {
			lc.subs[s.sessionID] = append(list[:i], list[i+1:]...)
			break
		}
	}
	lc.mu.Unlock()
}
