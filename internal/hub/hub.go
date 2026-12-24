package hub

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/NordSteph/hearth/internal/adapter"
	"github.com/NordSteph/hearth/internal/pairing"
	"github.com/NordSteph/hearth/internal/store"
)

const (
	// writeBuf is the per-connection outbound queue size. The write pump
	// is the only goroutine writing to the connection.
	writeBuf = 64
	// readLimit caps a single inbound message at 1 MiB.
	readLimit = 1 << 20
	// writeWait is the per-write deadline on the connection.
	writeWait = 10 * time.Second
	// pongWait is how long readPump waits for any activity (message or
	// pong) before considering the connection dead. Keepalive is a
	// transport-level concern only (Task 7 ruling); the frozen wire
	// protocol is not changed.
	pongWait = 60 * time.Second
	// pingPeriod pings clients well within pongWait.
	pingPeriod = (pongWait * 9) / 10
	// titleRunes truncates session titles (mirrors the mock agent).
	titleRunes = 40
	// errUnauthorized is the frozen error text for messages sent before
	// auth.ok (and for owner-only operations attempted by a device).
	errUnauthorized = "unauthorized"
	// errAgentNotFound is the frozen error text for an unknown agent.
	errAgentNotFound = "агент не найден"
	// maxPairAttempts — число неудачных pair-попыток на соединение
	// (Hearth v1, этап 2, ТЗ «Безопасность»: число попыток ограничено).
	// После исчерпания соединение закрывается.
	maxPairAttempts = 5
	// closeGrace даёт writePump доставить последний pair.err до закрытия
	// соединения после исчерпания попыток.
	closeGrace = 150 * time.Millisecond
	// errPairLimit — ответ на pair-попытку после исчерпания лимита.
	errPairLimit = "превышено число попыток"
)

// HubConfig bundles the hub dependencies.
type HubConfig struct {
	Pair     *pairing.Service
	Registry *adapter.Registry
	Store    *store.Store
	// PublicAddr — адрес публичного листенера демона (host:port).
	// Используется Origin-проверкой WS (Hearth v1, этап 2, ТЗ
	// «Безопасность»).
	PublicAddr string
}

// Hub serves WebSocket client connections: pairing, token auth, chat
// streaming through agents and device management.
type Hub struct {
	cfg      HubConfig
	upgrader websocket.Upgrader

	// mu guards clients, the registry of authenticated connections used
	// by BroadcastURL. Unauthenticated connections are not registered.
	mu      sync.Mutex
	clients map[*client]struct{}

	// tunnelURL — текущий публичный URL туннеля демона (фаза 3, задача 5).
	// Запоминается в BroadcastTunnelURL и досылается каждому клиенту
	// сразу после auth.ok, чтобы поздно подключившиеся (телефон,
	// переподключившийся после перезапуска туннеля) узнали актуальный
	// адрес без ожидания следующей смены.
	tunnelURL string
}

// New returns a Hub wired to the given dependencies.
func New(cfg HubConfig) *Hub {
	h := &Hub{cfg: cfg, clients: make(map[*client]struct{})}
	// Hearth v1, этап 2 (ТЗ «Безопасность»): allow-all CheckOrigin
	// (решение Task 7, v1.0) заменён списком разрешённых Origin —
	// собственный loopback-адрес демона и текущий адрес туннеля.
	h.upgrader = websocket.Upgrader{CheckOrigin: h.checkOrigin}
	return h
}

// checkOrigin — список разрешённых WS-соединений (Hearth v1, этап 2, ТЗ
// «Безопасность»: «WebSocket только со своего адреса»). Разрешены:
// loopback-Origin публичного порта демона и текущий Origin туннеля
// (trycloudflare). Origin отсутствует (не-браузерный клиент) — отказ.
func (h *Hub) checkOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return false
	}
	if h.loopbackPublicOrigin(origin) {
		return true
	}
	h.mu.Lock()
	tu := h.tunnelURL
	h.mu.Unlock()
	return sameOrigin(tu, origin)
}

// loopbackPublicOrigin проверяет, что origin — http://127.0.0.1:<порт>
// или http://localhost:<порт> того же порта, что и публичный листенер.
func (h *Hub) loopbackPublicOrigin(origin string) bool {
	_, port, err := net.SplitHostPort(h.cfg.PublicAddr)
	if err != nil || port == "" {
		return false
	}
	return origin == "http://127.0.0.1:"+port || origin == "http://localhost:"+port
}

// sameOrigin сравнивает Origin со scheme://host произвольного URL.
// Рантайт туннеля передаёт полный URL или только хост — второй
// трактуется как https (trycloudflare всегда выдаёт https).
func sameOrigin(rawURL, origin string) bool {
	if rawURL == "" {
		return false
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return !strings.Contains(rawURL, "://") && origin == "https://"+rawURL
	}
	return origin == u.Scheme+"://"+u.Host
}

// Handler returns the HTTP handler serving WebSocket connections. Mount
// it at /ws (phase-1 daemon main does exactly that).
func (h *Hub) Handler() http.Handler {
	return http.HandlerFunc(h.serve)
}

// serve upgrades the request and runs the connection until it closes.
func (h *Hub) serve(w http.ResponseWriter, r *http.Request) {
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c := &client{
		hub:  h,
		conn: conn,
		send: make(chan []byte, writeBuf),
		done: make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	go c.writePump()
	c.readPump(ctx) // blocks until the connection breaks; then cleans up
}

// client is one WebSocket connection. The authed/device fields are owned
// by the reader goroutine (guarded by mu for future handlers running in
// other goroutines); send/done are consumed by the write pump and by
// message senders, which must never block forever.
type client struct {
	hub  *Hub
	conn *websocket.Conn
	send chan []byte
	done chan struct{}

	closeOnce sync.Once
	cancel    context.CancelFunc

	mu     sync.Mutex
	authed bool
	device pairing.Device

	// pairAttempts — число неудачных pair-попыток; принадлежит горутине
	// чтения (handle вызывается из readPump), гонки нет.
	pairAttempts int
}

// close tears the connection down exactly once: cancels the per-connection
// context (stopping chat streams), wakes the write pump, closes the socket
// and removes the client from the broadcast registry.
func (c *client) close() {
	c.closeOnce.Do(func() {
		c.cancel()
		close(c.done)
		c.conn.Close()
		h := c.hub
		h.mu.Lock()
		delete(h.clients, c)
		h.mu.Unlock()
	})
}

// writePump is the sole writer to the connection; all outbound messages
// are marshalled before being enqueued on send.
func (c *client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()
	for {
		select {
		case data := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
				c.close()
				return
			}
		case <-ticker.C:
			// Keepalive ping (Task 7 ruling): transport level only; the
			// frozen protocol has no ping frames of its own.
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.close()
				return
			}
		case <-c.done:
			return
		}
	}
}

// readPump reads messages until the connection breaks, then closes it.
func (c *client) readPump(ctx context.Context) {
	defer c.close()
	c.conn.SetReadLimit(readLimit)
	// Keepalive (Task 7 ruling): every message or pong extends the read
	// deadline; a dead connection is reaped after pongWait.
	_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(pongWait))
	})
	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
		c.handle(ctx, data)
	}
}

// sendJSON marshals v and queues it for the write pump. Once the
// connection is done the message is dropped: nothing is written after
// Close.
func (c *client) sendJSON(v any) {
	data, err := json.Marshal(v)
	if err != nil {
		return
	}
	select {
	case c.send <- data:
	case <-c.done:
	}
}

// setAuthed records the authenticated device on the connection.
func (c *client) setAuthed(dev pairing.Device) {
	c.mu.Lock()
	c.authed = true
	c.device = dev
	c.mu.Unlock()
}

// authState returns the connection's auth state.
func (c *client) authState() (bool, pairing.Device) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.authed, c.device
}

// handle decodes one inbound message and dispatches it. Before auth.ok
// only pair and auth are accepted; everything else yields
// auth.err{"unauthorized"}.
func (c *client) handle(ctx context.Context, data []byte) {
	var m envelope
	if err := json.Unmarshal(data, &m); err != nil {
		c.sendJSON(authErrMsg{Type: msgAuthErr, Error: "invalid JSON"})
		return
	}
	switch m.Type {
	case msgPair:
		c.handlePair(m)
		return
	case msgAuth:
		c.handleAuth(m)
		return
	}
	authed, dev := c.authState()
	if !authed {
		c.sendJSON(authErrMsg{Type: msgAuthErr, Error: errUnauthorized})
		return
	}
	switch m.Type {
	case msgAgentsList:
		c.handleAgentsList(ctx, m)
	case msgChatSend:
		c.handleChatSend(ctx, m, dev)
	case msgSessionsList:
		c.handleSessionsList(ctx, m)
	case msgDevicesList:
		c.handleDevicesList(m, dev)
	case msgDeviceRevoke:
		c.handleDeviceRevoke(m, dev)
	case msgHistorySessions:
		c.handleHistorySessions(ctx, m)
	case msgHistoryMessages:
		c.handleHistoryMessages(ctx, m)
	case msgTaskStop:
		c.handleTaskStop(ctx, m)
	case msgApprovalRespond:
		c.handleApprovalRespond(ctx, m)
	case msgClarifyRespond:
		c.handleClarifyRespond(ctx, m)
	default:
		// Unknown message types are ignored; the protocol is frozen.
	}
}

// handlePair consumes a pair code and returns the issued token. The
// connection is NOT authenticated by pairing (the client must auth
// separately). Tokens are never logged.
func (c *client) handlePair(m envelope) {
	// Hearth v1, этап 2: лимит попыток исчерпан — ответ и (ниже) закрытие.
	if c.pairAttempts >= maxPairAttempts {
		c.sendJSON(pairErrMsg{Type: msgPairErr, Error: errPairLimit})
		return
	}
	token, dev, err := c.hub.cfg.Pair.Pair(m.Code, m.DeviceName)
	if err != nil {
		c.pairAttempts++
		c.sendJSON(pairErrMsg{Type: msgPairErr, Error: pairErrorText(err)})
		if c.pairAttempts >= maxPairAttempts {
			// Перебор кода с этого соединения остановлен: закрываем
			// соединение после доставки последней ошибки (closeGrace).
			time.AfterFunc(closeGrace, c.close)
		}
		return
	}
	c.sendJSON(pairOKMsg{
		Type:     msgPairOK,
		DeviceID: dev.ID,
		Token:    token,
		Role:     dev.Role,
	})
}

// handleAuth authenticates the connection by token and registers it for
// broadcasts. The role comes from the stored device.
func (c *client) handleAuth(m envelope) {
	dev, err := c.hub.cfg.Pair.Authenticate(m.Token)
	if err != nil {
		c.sendJSON(authErrMsg{Type: msgAuthErr, Error: authErrorText(err)})
		return
	}
	c.setAuthed(dev)
	h := c.hub
	h.mu.Lock()
	h.clients[c] = struct{}{}
	tunnelURL := h.tunnelURL
	h.mu.Unlock()
	c.sendJSON(authOKMsg{Type: msgAuthOK, DeviceID: dev.ID, Role: dev.Role})
	// Фаза 3, задача 5: если публичный URL туннеля уже известен, досылаем
	// его сразу после auth.ok — поздно подключившийся клиент узнаёт
	// актуальный адрес без ожидания следующей смены.
	if tunnelURL != "" {
		c.sendJSON(tunnelURLMsg{Type: msgTunnelURL, URL: tunnelURL})
	}
}

// handleAgentsList answers agents.list with the registry contents and
// each agent's status; an agent whose Status errors is reported offline.
func (c *client) handleAgentsList(ctx context.Context, m envelope) {
	agents := c.hub.cfg.Registry.List()
	out := make([]agentDTO, 0, len(agents))
	for _, a := range agents {
		status, err := a.Status(ctx)
		if err != nil {
			status = "offline"
		}
		out = append(out, agentDTO{ID: a.ID(), Name: a.Name(), Status: status})
	}
	c.sendJSON(agentsListOutMsg{Type: msgAgentsList, ReqID: m.ReqID, Agents: out})
}

// handleChatSend stores the user message immediately, then streams the
// agent reply in a separate goroutine (deltas -> chat.done).
//
// Session ids: when the client sends none, the hub creates its own store
// session id and passes an empty SessionID to the agent (the agent keeps
// its own session view, e.g. "sess-1" for the mock); deltas and chat.done
// carry the store session id, which is what ListMessages queries. When the
// client sends a session_id, it is passed to the agent and mirrored into
// the store if unknown, so continuations persist.
//
// Hearth v1, этап 3: for agents that implement adapter.SessionCreator
// (like hermesgw), a new session is created on the agent side and its
// agent-issued id becomes the session id; the session is mirrored into the
// store so persistence (AddMessage and the stream) keeps working.
func (c *client) handleChatSend(ctx context.Context, m envelope, dev pairing.Device) {
	agent, err := c.hub.cfg.Registry.Get(m.Agent)
	if err != nil {
		c.sendJSON(chatErrMsg{Type: msgChatErr, ReqID: m.ReqID, Error: errAgentNotFound})
		return
	}
	sid := m.SessionID
	agentSid := m.SessionID
	if creator, ok := agent.(adapter.SessionCreator); ok && sid == "" {
		// Agent-side session creation (hermesgw: session.create RPC).
		var err error
		agentSid, err = creator.CreateSession(ctx, titleOf(m.Text))
		if err != nil {
			c.sendJSON(chatErrMsg{Type: msgChatErr, ReqID: m.ReqID, Error: err.Error()})
			return
		}
		sid = agentSid
		// Mirror the agent-side session into the store: AddMessage below
		// and the stream persistence both require the session to exist.
		// Tolerant mirror: if the agent handed back a session the store
		// already knows (gateway-side resolve, retry after a lost reply),
		// the mirror exists — continue on it instead of failing the chat.
		if !c.sessionExists(agent.ID(), sid) {
			if err := c.hub.cfg.Store.CreateSession(sid, agent.ID(), dev.ID, titleOf(m.Text)); err != nil {
				c.sendJSON(chatErrMsg{Type: msgChatErr, ReqID: m.ReqID, Error: storeErrorText(err)})
				return
			}
		}
	} else if sid == "" {
		// Store-local session id (mock/REST agents).
		sid, err = newSessionID()
		if err != nil {
			c.sendJSON(chatErrMsg{Type: msgChatErr, ReqID: m.ReqID, Error: err.Error()})
			return
		}
		agentSid = "" // let the agent create its own session
		if err := c.hub.cfg.Store.CreateSession(sid, agent.ID(), dev.ID, titleOf(m.Text)); err != nil {
			c.sendJSON(chatErrMsg{Type: msgChatErr, ReqID: m.ReqID, Error: err.Error()})
			return
		}
	} else if !c.sessionExists(agent.ID(), sid) {
		// Mirror an agent-side session id into the store so the history
		// of a continued session persists.
		_ = c.hub.cfg.Store.CreateSession(sid, agent.ID(), dev.ID, titleOf(m.Text))
	}
	// The user message is written once, immediately at chat.send.
	if err := c.hub.cfg.Store.AddMessage(sid, "user", m.Text); err != nil {
		c.sendJSON(chatErrMsg{Type: msgChatErr, ReqID: m.ReqID, Error: storeErrorText(err)})
		return
	}
	c.startStream(ctx, agent, agentSid, sid, m.ReqID, m.Text)
}

// sessionExists reports whether the store knows a session of the agent.
func (c *client) sessionExists(agentID, sessionID string) bool {
	sessions, err := c.hub.cfg.Store.ListSessions(agentID)
	if err != nil {
		return false
	}
	for _, s := range sessions {
		if s.ID == sessionID {
			return true
		}
	}
	return false
}

// startStream runs one agent chat in its own goroutine: Recv chunks are
// forwarded as chat.delta messages in order. The accumulated assistant
// text is written to the store exactly once on every exit path — full
// text on chat.done, partial text if the connection drops mid-stream.
// agentSid goes to the agent ("" lets it create its own session); sid is
// the store session id carried in deltas/done and used for persistence.
func (c *client) startStream(ctx context.Context, agent adapter.Agent, agentSid, sid, reqID, text string) {
	go func() {
		stream, err := agent.Chat(ctx, adapter.ChatRequest{SessionID: agentSid, Text: text})
		if err != nil {
			c.sendJSON(chatErrMsg{Type: msgChatErr, ReqID: reqID, Error: err.Error()})
			return
		}

		// Watcher: Recv blocks, so closing the stream when the connection
		// context is cancelled is the only way to unblock an interrupted
		// stream. The hub owns stream lifecycle: it always closes it.
		stop := make(chan struct{})
		defer close(stop)
		go func() {
			select {
			case <-ctx.Done():
				_ = stream.Close()
			case <-stop:
			}
		}()

		var sb strings.Builder
		saved := false
		save := func() {
			if saved {
				return
			}
			saved = true
			if sb.Len() > 0 {
				_ = c.hub.cfg.Store.AddMessage(sid, "assistant", sb.String())
			}
		}
		defer save()

		for {
			chunk, err := stream.Recv()
			if err != nil {
				switch {
				case errors.Is(err, io.EOF):
					// Persist before chat.done is delivered: the client may
					// read the history as soon as it sees chat.done.
					save()
					c.sendJSON(chatDoneMsg{Type: msgChatDone, ReqID: reqID, SessionID: sid})
				case ctx.Err() != nil:
					// Connection closed mid-stream: the partial answer is
					// saved by the deferred save, exactly once.
				default:
					c.sendJSON(chatErrMsg{Type: msgChatErr, ReqID: reqID, Error: err.Error()})
				}
				return
			}
			// Hearth v1, stage 5: control-события шлются клиенту как
			// отдельные сообщения (без req_id) и не попадают в историю.
			if chunk.Control != nil {
				c.sendControlEvent(chunk.Control, sid)
				continue
			}
			sb.WriteString(chunk.Text)
			c.sendJSON(chatDeltaMsg{
				Type:      msgChatDelta,
				ReqID:     reqID,
				SessionID: sid,
				Text:      chunk.Text,
			})
			if chunk.Done {
				save()
				c.sendJSON(chatDoneMsg{Type: msgChatDone, ReqID: reqID, SessionID: sid})
				return
			}
		}
	}()
}

// handleTaskStop останавливает запущенную задачу сессии (Hearth v1,
// этап 5). Агент должен реализовывать adapter.TaskControl; неизвестный
// агент и агент без поддержки отвечают task.err.
func (c *client) handleTaskStop(ctx context.Context, m envelope) {
	agent, err := c.hub.cfg.Registry.Get(m.Agent)
	if err != nil {
		c.sendJSON(taskErrMsg{Type: msgTaskErr, ReqID: m.ReqID, Error: errAgentNotFound})
		return
	}
	tc, ok := agent.(adapter.TaskControl)
	if !ok {
		c.sendJSON(taskErrMsg{Type: msgTaskErr, ReqID: m.ReqID, Error: "агент не поддерживает управление задачей: " + m.Agent})
		return
	}
	if err := tc.InterruptTask(ctx, m.SessionID); err != nil {
		c.sendJSON(taskErrMsg{Type: msgTaskErr, ReqID: m.ReqID, Error: err.Error()})
		return
	}
	c.sendJSON(taskOKMsg{Type: msgTaskOK, ReqID: m.ReqID, SessionID: m.SessionID})
}

// handleApprovalRespond отвечает на ожидающее подтверждение (Hearth v1,
// этап 5): choice обязан входить в choices события approval.request —
// проверку выполняет шлюз агента, хаб передаёт параметры как есть.
func (c *client) handleApprovalRespond(ctx context.Context, m envelope) {
	agent, err := c.hub.cfg.Registry.Get(m.Agent)
	if err != nil {
		c.sendJSON(promptErrMsg{Type: msgPromptErr, ReqID: m.ReqID, Error: errAgentNotFound})
		return
	}
	tc, ok := agent.(adapter.TaskControl)
	if !ok {
		c.sendJSON(promptErrMsg{Type: msgPromptErr, ReqID: m.ReqID, Error: "агент не поддерживает управление задачей: " + m.Agent})
		return
	}
	if err := tc.RespondApproval(ctx, m.SessionID, m.Generation, m.PromptID, m.Choice); err != nil {
		c.sendJSON(promptErrMsg{Type: msgPromptErr, ReqID: m.ReqID, Error: err.Error()})
		return
	}
	c.sendJSON(promptOKMsg{Type: msgPromptOK, ReqID: m.ReqID, SessionID: m.SessionID, PromptID: m.PromptID})
}

// handleClarifyRespond отвечает на вопрос агента (Hearth v1, этап 5).
// Пустой answer — документированный шлюзом «пропуск» и не ошибка.
func (c *client) handleClarifyRespond(ctx context.Context, m envelope) {
	agent, err := c.hub.cfg.Registry.Get(m.Agent)
	if err != nil {
		c.sendJSON(promptErrMsg{Type: msgPromptErr, ReqID: m.ReqID, Error: errAgentNotFound})
		return
	}
	tc, ok := agent.(adapter.TaskControl)
	if !ok {
		c.sendJSON(promptErrMsg{Type: msgPromptErr, ReqID: m.ReqID, Error: "агент не поддерживает управление задачей: " + m.Agent})
		return
	}
	if err := tc.RespondClarify(ctx, m.SessionID, m.Generation, m.PromptID, m.Answer); err != nil {
		c.sendJSON(promptErrMsg{Type: msgPromptErr, ReqID: m.ReqID, Error: err.Error()})
		return
	}
	c.sendJSON(promptOKMsg{Type: msgPromptOK, ReqID: m.ReqID, SessionID: m.SessionID, PromptID: m.PromptID})
}

// sendControlEvent форвардит одно control-событие адаптера клиенту
// (Hearth v1, этап 5). Control-сообщения несут session_id стора и не несут
// req_id: они принадлежат ходу сессии, а не одному chat.send.
func (c *client) sendControlEvent(ce *adapter.ControlEvent, sid string) {
	switch ce.Kind {
	case msgApprovalRequest:
		c.sendJSON(approvalRequestMsg{
			Type:        msgApprovalRequest,
			SessionID:   sid,
			PromptID:    ce.PromptID,
			Generation:  ce.Generation,
			Command:     ce.Command,
			Description: ce.Description,
			Choices:     ce.Choices,
		})
	case msgClarifyRequest:
		c.sendJSON(clarifyRequestMsg{
			Type:        msgClarifyRequest,
			SessionID:   sid,
			PromptID:    ce.PromptID,
			Generation:  ce.Generation,
			Question:    ce.Question,
			Choices:     ce.Choices,
			MultiSelect: ce.MultiSelect,
		})
	case msgApprovalSettled, msgClarifySettled:
		c.sendJSON(controlSettledMsg{
			Type:       ce.Kind,
			SessionID:  sid,
			PromptID:   ce.PromptID,
			Generation: ce.Generation,
		})
	}
	// Неизвестные Kind игнорируются: протокол заморожен.
}

// handleSessionsList answers sessions.list from the agent's session view.
// An unknown agent yields chat.err (the protocol has no sessions.err).
func (c *client) handleSessionsList(ctx context.Context, m envelope) {
	agent, err := c.hub.cfg.Registry.Get(m.Agent)
	if err != nil {
		c.sendJSON(chatErrMsg{Type: msgChatErr, ReqID: m.ReqID, Error: errAgentNotFound})
		return
	}
	infos, err := agent.Sessions(ctx)
	if err != nil {
		c.sendJSON(chatErrMsg{Type: msgChatErr, ReqID: m.ReqID, Error: err.Error()})
		return
	}
	out := make([]sessionDTO, 0, len(infos))
	for _, s := range infos {
		out = append(out, sessionDTO{ID: s.ID, Title: s.Title, UpdatedAt: s.UpdatedAt})
	}
	c.sendJSON(sessionsListOutMsg{Type: msgSessionsList, ReqID: m.ReqID, Sessions: out})
}

// handleDevicesList answers devices.list; owner-only (a device gets
// auth.err{"unauthorized"} — the protocol has no devices.err).
func (c *client) handleDevicesList(m envelope, dev pairing.Device) {
	if dev.Role != store.RoleOwner {
		c.sendJSON(authErrMsg{Type: msgAuthErr, Error: errUnauthorized})
		return
	}
	devs, err := c.hub.cfg.Store.ListDevices()
	if err != nil {
		c.sendJSON(authErrMsg{Type: msgAuthErr, Error: err.Error()})
		return
	}
	out := make([]deviceDTO, 0, len(devs))
	for _, d := range devs {
		out = append(out, deviceDTO{
			ID:        d.ID,
			Name:      d.Name,
			Role:      d.Role,
			CreatedAt: nil, // store.Device does not track creation time yet
			Revoked:   d.RevokedAt != nil,
		})
	}
	c.sendJSON(devicesListOutMsg{Type: msgDevicesList, ReqID: m.ReqID, Devices: out})
}

// handleDeviceRevoke revokes a device on behalf of the caller; the
// owner-only check lives in pairing.Revoke (ErrNotOwner otherwise).
func (c *client) handleDeviceRevoke(m envelope, dev pairing.Device) {
	if err := c.hub.cfg.Pair.Revoke(m.DeviceID, dev.ID); err != nil {
		c.sendJSON(deviceRevokeErrMsg{Type: msgDeviceRevokeErr, Error: revokeErrorText(err)})
		return
	}
	c.sendJSON(deviceRevokeOKMsg{Type: msgDeviceRevokeOK, ReqID: m.ReqID})
}

// BroadcastURL sends server.url to every authenticated connection. It is
// the phase-3 stub for advertising the daemon's remote WebSocket endpoint.
func (h *Hub) BroadcastURL(url string) {
	h.mu.Lock()
	clients := make([]*client, 0, len(h.clients))
	for c := range h.clients {
		clients = append(clients, c)
	}
	h.mu.Unlock()

	data, err := json.Marshal(serverURLMsg{Type: msgServerURL, URL: url})
	if err != nil {
		return
	}
	for _, c := range clients {
		select {
		case c.send <- data:
		case <-c.done:
		}
	}
}

// BroadcastTunnelURL sends tunnel.url — the daemon's public tunnel URL —
// to every authenticated connection (phase-3 task 4). Called when the
// cloudflared URL changes, paired with the LAN UDP beacon so both remote
// and local clients learn the current address. The URL is also stored as
// the hub's current tunnel URL and pushed to clients that authenticate
// later (phase-3 task 5).
func (h *Hub) BroadcastTunnelURL(url string) {
	h.mu.Lock()
	h.tunnelURL = url
	clients := make([]*client, 0, len(h.clients))
	for c := range h.clients {
		clients = append(clients, c)
	}
	h.mu.Unlock()

	data, err := json.Marshal(tunnelURLMsg{Type: msgTunnelURL, URL: url})
	if err != nil {
		return
	}
	for _, c := range clients {
		select {
		case c.send <- data:
		case <-c.done:
		}
	}
}

// handleHistorySessions answers history.sessions with the agent's store
// sessions (hub history, not the agent-side view). Unknown agent -> empty
// list, not an error. Store failure -> history.err.
func (c *client) handleHistorySessions(ctx context.Context, m envelope) {
	sessions, err := c.hub.cfg.Store.ListSessions(m.Agent)
	if err != nil {
		c.sendJSON(historyErrMsg{Type: msgHistoryErr, ReqID: m.ReqID, Error: err.Error()})
		return
	}
	out := historySessionsOutMsg{
		Type:  msgHistorySessions,
		ReqID: m.ReqID,
		Agent: m.Agent,
	}
	out.Sessions = make([]historySessionDTO, 0, len(sessions))
	for _, s := range sessions {
		out.Sessions = append(out.Sessions, historySessionDTO{
			ID:        s.ID,
			Title:     s.Title,
			CreatedAt: s.CreatedAt.UTC().Format(time.RFC3339),
		})
	}
	c.sendJSON(out)
}

// handleHistoryMessages answers history.messages. If the agent implements
// adapter.HistoryAgent (like hermesgw), the agent's transcript is used;
// otherwise the store transcript is returned. limit <= 0 means all messages;
// limit > 0 the most recent ones, oldest first. Unknown session/agent -> empty
// list. Store/agent failure -> history.err.
func (c *client) handleHistoryMessages(ctx context.Context, m envelope) {
	var msgs []adapter.Message
	var err error
	useStore := true
	if m.Agent != "" {
		if agent, lookupErr := c.hub.cfg.Registry.Get(m.Agent); lookupErr == nil {
			if histAgent, ok := agent.(adapter.HistoryAgent); ok {
				msgs, err = histAgent.History(ctx, m.SessionID, m.Limit)
				useStore = false
			}
		}
	}
	if useStore {
		storeMsgs, storeErr := c.hub.cfg.Store.ListMessages(m.SessionID, m.Limit)
		if storeErr != nil {
			c.sendJSON(historyErrMsg{Type: msgHistoryErr, ReqID: m.ReqID, Error: storeErr.Error()})
			return
		}
		msgs = make([]adapter.Message, 0, len(storeMsgs))
		for _, msg := range storeMsgs {
			msgs = append(msgs, adapter.Message{
				Role:      msg.Role,
				Text:      msg.Text,
				CreatedAt: msg.CreatedAt,
			})
		}
	}
	if err != nil {
		c.sendJSON(historyErrMsg{Type: msgHistoryErr, ReqID: m.ReqID, Error: err.Error()})
		return
	}
	out := historyMessagesOutMsg{
		Type:      msgHistoryMessages,
		ReqID:     m.ReqID,
		SessionID: m.SessionID,
	}
	out.Messages = make([]historyMessageDTO, 0, len(msgs))
	for _, msg := range msgs {
		out.Messages = append(out.Messages, historyMessageDTO{
			Role:      msg.Role,
			Text:      msg.Text,
			CreatedAt: msg.CreatedAt.UTC().Format(time.RFC3339),
		})
	}
	c.sendJSON(out)
}

// newSessionID returns a random 32-char hex session id.
func newSessionID() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

// titleOf truncates text to titleRunes runes for use as a session title.
func titleOf(text string) string {
	r := []rune(text)
	if len(r) > titleRunes {
		r = r[:titleRunes]
	}
	return string(r)
}

// pairErrorText maps pair/store sentinels to clear client-facing text.
func pairErrorText(err error) string {
	switch {
	case errors.Is(err, store.ErrPairCodeExpired):
		return "код Pair устарел"
	case errors.Is(err, store.ErrPairCodeUsed):
		return "код Pair уже использован"
	case errors.Is(err, store.ErrNotFound):
		return "код Pair не найден"
	default:
		return err.Error()
	}
}

// authErrorText maps pairing sentinels to clear client-facing text.
func authErrorText(err error) string {
	switch {
	case errors.Is(err, pairing.ErrUnknownToken):
		return "неизвестный токен"
	case errors.Is(err, pairing.ErrTokenRevoked):
		return "токен отозван"
	default:
		return err.Error()
	}
}

// revokeErrorText maps pairing/store sentinels to clear client-facing text.
func revokeErrorText(err error) string {
	switch {
	case errors.Is(err, pairing.ErrNotOwner):
		return "операция требует роль owner"
	case errors.Is(err, pairing.ErrOwnerProtected):
		return "владельца нельзя отозвать"
	case errors.Is(err, store.ErrNotFound):
		return "устройство не найдено"
	default:
		return err.Error()
	}
}

// storeErrorText maps store sentinels to clear client-facing text.
func storeErrorText(err error) string {
	if errors.Is(err, store.ErrNotFound) {
		return "сессия не найдена"
	}
	return err.Error()
}
