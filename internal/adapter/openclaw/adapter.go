package openclaw

// Adapter реализует контракт internal/adapter.Agent поверх gateway RPC
// (chat.send + agent-события, sessions.list) поверх client.go handshake.
//
// Подключение ленивое: первый вызов Status/Chat/Sessions выполняет Dial;
// фоновых ретраев нет (reconnect-on-demand): если соединение разорвалось,
// следующий вызов переподключается. Соединение переиспользуется между
// вызовами; все RPC сериализуются через одного reader-горутину-диспетчера.
//
// Секреты (gateway-токен, deviceToken, приватный ключ) не логируются
// и не попадают в тексты ошибок.

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/NordSteph/hearth/internal/adapter"
)

// ErrDisconnected возвращается стримом и RPC-вызовами, если соединение
// с gateway разорвалось (ожидаемое поведение: следующий вызов Chat/Sessions
// переподключается).
var ErrDisconnected = errors.New("openclaw: соединение с gateway разорвано")

// errStreamClosed возвращается Recv после явного Close стрима.
var errStreamClosed = errors.New("openclaw: stream closed")

// reqCounter — счётчик id запросов (уникальны в пределах процесса).
var reqCounter atomic.Int64

// nextRequestID генерирует уникальный id RPC-запроса.
func nextRequestID() string {
	return fmt.Sprintf("hearth-%d", reqCounter.Add(1))
}

// newUUID возвращает uuid-подобную строку v4 (crypto/rand, формат 8-4-4-4-12).
func newUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand не должен отваливаться; фолбэк — время (не секрет).
		now := time.Now().UnixNano()
		return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
			uint32(now), uint16(now>>32), uint16(now>>16), uint16(now>>48), now)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// AdapterConfig описывает подключение OpenClawAdapter к gateway.
type AdapterConfig struct {
	// WSURL — адрес gateway, например ws://127.0.0.1:18789.
	WSURL string
	// GatewayToken — bootstrap-токен gateway (может быть пустым, device-only).
	// Значение не логируется и не включается в тексты ошибок.
	GatewayToken string
	// IdentityPath — путь к openclaw-device.json (создаётся при отсутствии).
	IdentityPath string
	// TokenPath — путь к openclaw-device-token.json (пустая строка — не персистить).
	TokenPath string
	// AgentID — ID() адаптера (по умолчанию "openclaw").
	AgentID string
	// AgentName — Name() адаптера (по умолчанию "OpenClaw").
	AgentName string
	// Dialer — кастомный websocket-диалер (опционально, для тестов).
	Dialer *websocket.Dialer
}

// Adapter реализует adapter.Agent; safe for concurrent use.
type Adapter struct {
	cfg      AdapterConfig
	identity *DeviceIdentity

	mu   sync.Mutex
	conn *gatewayConn
}

// Compile-time проверка контракта.
var _ adapter.Agent = (*Adapter)(nil)

// New валидирует конфиг и загружает (или создаёт) device identity.
// Сетевых операций не выполняет: подключение ленивое.
func New(cfg AdapterConfig) (*Adapter, error) {
	if strings.TrimSpace(cfg.WSURL) == "" {
		return nil, errors.New("openclaw: WSURL is required")
	}
	if strings.TrimSpace(cfg.AgentID) == "" {
		cfg.AgentID = "openclaw"
	}
	if strings.TrimSpace(cfg.AgentName) == "" {
		cfg.AgentName = "OpenClaw"
	}

	var id *DeviceIdentity
	var err error
	if cfg.IdentityPath == "" {
		id, err = GenerateIdentity()
	} else {
		id, err = LoadOrCreateIdentity(cfg.IdentityPath)
	}
	if err != nil {
		return nil, err
	}
	return &Adapter{cfg: cfg, identity: id}, nil
}

// ID возвращает идентификатор адаптера (Cfg.AgentID, по умолчанию "openclaw").
func (a *Adapter) ID() string { return a.cfg.AgentID }

// Name возвращает человекочитаемое имя адаптера (Cfg.AgentName, по умолчанию "OpenClaw").
func (a *Adapter) Name() string { return a.cfg.AgentName }

// Status возвращает состояние соединения без сетевых операций:
// нет подключения => "offline" (без ошибки); handshake завершён и
// соединение жив => "online"; PAIRING_REQUIRED => "auth_error".
func (a *Adapter) Status(_ context.Context) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.conn == nil {
		return "offline", nil
	}
	switch a.conn.client.State() {
	case StateReady:
		if a.conn.alive() {
			return "online", nil
		}
		return "offline", nil
	case StateWaitingPairing:
		return "auth_error", nil
	default:
		return "offline", nil
	}
}

// Chat отправляет chat.send и возвращает pull-стрим ответа.
//
// sessionKey: если SessionID пуст — генерируется новый ключ
// ("hearth-<uuid>"); иначе используется SessionID как sessionKey.
// Параметры chat.send содержат только обязательные поля:
// sessionKey, message (строка), idempotencyKey.
//
// Стрим: текстовые дельты из agent-событий (data.text/delta/content),
// терминальное событие (data.status completed) завершает поток io.EOF;
// failed/cancelled и res ok:false на chat.send — ошибкой; разрыв
// соединения — ErrDisconnected. Close/отмена контекста — отмена стрима.
func (a *Adapter) Chat(ctx context.Context, req adapter.ChatRequest) (adapter.Stream, error) {
	g, err := a.ensureConn(ctx)
	if err != nil {
		return nil, err
	}

	sessionKey := req.SessionID
	if sessionKey == "" {
		sessionKey = "hearth-" + newUUID()
	}
	params := map[string]any{
		"sessionKey":     sessionKey,
		"message":        req.Text,
		"idempotencyKey": newUUID(),
	}

	reqCtx, cancel := context.WithCancel(ctx)
	s := &chatStream{
		ch:      make(chan streamItem),
		ctx:     reqCtx,
		cancel:  cancel,
		closeCh: make(chan struct{}),
		g:       g,
		sub:     &agentSub{ch: make(chan *eventFrame, 64), done: make(chan struct{})},
	}
	g.addSub(s.sub)
	go s.pump(nextRequestID(), params)
	return s, nil
}

// Sessions возвращает список сессий gateway (sessions.list).
// Парсер толерантен: payload — массив или объект с полем
// sessions/items/data; поля id/key, title/label/name, updatedAt/updated_at (мс).
func (a *Adapter) Sessions(ctx context.Context) ([]adapter.SessionInfo, error) {
	g, err := a.ensureConn(ctx)
	if err != nil {
		return nil, err
	}
	payload, err := g.call(ctx, "sessions.list", map[string]any{})
	if err != nil {
		return nil, err
	}
	return parseSessions(payload)
}

// Close закрывает текущее соединение (если есть) и освобождает ресурсы.
// Идемпотентен; после Close следующий вызов Chat/Sessions переподключается.
func (a *Adapter) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.conn == nil {
		return nil
	}
	c := a.conn.client
	a.conn = nil
	return c.Close()
}

// ensureConn возвращает живое соединение, выполняя ленивый Dial при
// необходимости. Соединение в состоянии WaitingPairing кэшируется:
// повторные вызовы сразу возвращают ErrPairingRequired (без ретраев).
func (a *Adapter) ensureConn(ctx context.Context) (*gatewayConn, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.conn != nil {
		st := a.conn.client.State()
		if st == StateWaitingPairing {
			return nil, fmt.Errorf("openclaw: %w", ErrPairingRequired)
		}
		if st == StateReady && a.conn.alive() {
			return a.conn, nil
		}
		// Мёртвое или закрытое соединение — убираем и переподключаемся.
		a.conn.client.Close()
		a.conn = nil
	}

	client, err := Dial(ctx, Config{
		WSURL:        a.cfg.WSURL,
		GatewayToken: a.cfg.GatewayToken,
		Identity:     a.identity,
		TokenPath:    a.cfg.TokenPath,
		Dialer:       a.cfg.Dialer,
	})
	if err != nil {
		if errors.Is(err, ErrPairingRequired) && client != nil {
			// Кэшируем состояние ожидания одобрения: Status => auth_error,
			// повторные вызовы не ретраят.
			a.conn = newGatewayConn(client, false)
			return nil, err
		}
		return nil, err
	}
	// Снимаем дедлайны handshake: RPC-слой и readLoop работают без них.
	client.conn.SetReadDeadline(time.Time{})
	client.conn.SetWriteDeadline(time.Time{})
	a.conn = newGatewayConn(client, true)
	return a.conn, nil
}

// ---------------------------------------------------------------------------
// gatewayConn: обёртка над Client с единым reader-диспетчером кадров.
// ---------------------------------------------------------------------------

// eventFrame — кадр gateway с учётом seq (в client.go wireFrame его нет).
type eventFrame struct {
	Type    string          `json:"type"`
	ID      string          `json:"id,omitempty"`
	Event   string          `json:"event,omitempty"`
	OK      *bool           `json:"ok,omitempty"`
	Seq     *int64          `json:"seq,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// agentSub — подписка на agent-события одного chat-стрима.
// done закрывается при завершении стрима: рассылка в readLoop обязана
// уметь от него отстать, иначе полный буфер ch блокирует диспетчер навсегда.
type agentSub struct {
	ch    chan *eventFrame
	done  chan struct{}
	once  sync.Once
	mu    sync.Mutex
	runID string
}

func (s *agentSub) close() { s.once.Do(func() { close(s.done) }) }

func (s *agentSub) setRunID(id string) {
	s.mu.Lock()
	s.runID = id
	s.mu.Unlock()
}

func (s *agentSub) getRunID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runID
}

// gatewayConn — активное соединение с диспетчером кадров.
type gatewayConn struct {
	client *Client

	writeMu    sync.Mutex
	mu         sync.Mutex
	waiters    map[string]chan *eventFrame
	subs       map[*agentSub]struct{}
	readErr    error
	readerDone chan struct{}
}

func newGatewayConn(c *Client, startReader bool) *gatewayConn {
	g := &gatewayConn{
		client:     c,
		waiters:    make(map[string]chan *eventFrame),
		subs:       make(map[*agentSub]struct{}),
		readerDone: make(chan struct{}),
	}
	if startReader {
		go g.readLoop()
	}
	return g
}

// alive возвращает true, если reader-гортина ещё работает.
func (g *gatewayConn) alive() bool {
	select {
	case <-g.readerDone:
		return false
	default:
		return true
	}
}

// readLoop — единственный читатель соединения: res-кадры.dispatch-ятся
// по waiters[id], agent-события — всем подписчикам. Прочие кадры игнорируются.
func (g *gatewayConn) readLoop() {
	defer close(g.readerDone)
	for {
		var f eventFrame
		if err := g.client.conn.ReadJSON(&f); err != nil {
			g.mu.Lock()
			g.readErr = err
			g.mu.Unlock()
			return
		}
		switch {
		case f.Type == "res":
			g.mu.Lock()
			ch, ok := g.waiters[f.ID]
			if ok {
				delete(g.waiters, f.ID)
			}
			g.mu.Unlock()
			if ok {
				select {
				case ch <- &f:
				default:
				}
			}
		case f.Type == "event" && f.Event == "agent":
			g.mu.Lock()
			subs := make([]*agentSub, 0, len(g.subs))
			for s := range g.subs {
				subs = append(subs, s)
			}
			g.mu.Unlock()
			for _, s := range subs {
				select {
				case s.ch <- &f:
				case <-s.done:
				case <-g.readerDone:
					return
				}
			}
		}
		// Прочие кадры (не agent-события, нерелевантные res) игнорируем.
	}
}

// write отправляет кадр под write-мьютексом (gorilla: один писатель).
func (g *gatewayConn) write(v any) error {
	g.writeMu.Lock()
	defer g.writeMu.Unlock()
	return g.client.conn.WriteJSON(v)
}

func (g *gatewayConn) addSub(s *agentSub) {
	g.mu.Lock()
	g.subs[s] = struct{}{}
	g.mu.Unlock()
}

func (g *gatewayConn) removeSub(s *agentSub) {
	g.mu.Lock()
	delete(g.subs, s)
	g.mu.Unlock()
}

// deadErr формирует ошибку разрыва соединения (wrapped ErrDisconnected).
func (g *gatewayConn) deadErr() error {
	g.mu.Lock()
	readErr := g.readErr
	g.mu.Unlock()
	if readErr != nil {
		return fmt.Errorf("openclaw: connection lost: %w (%v)", ErrDisconnected, readErr)
	}
	return fmt.Errorf("openclaw: %w", ErrDisconnected)
}

// call выполняет запрос method и ждёт res-ответ; возвращает payload.
func (g *gatewayConn) call(ctx context.Context, method string, params map[string]any) (json.RawMessage, error) {
	id := nextRequestID()
	ch := make(chan *eventFrame, 1)

	g.mu.Lock()
	if !g.alive() {
		g.mu.Unlock()
		return nil, g.deadErr()
	}
	g.waiters[id] = ch
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		delete(g.waiters, id)
		g.mu.Unlock()
	}()

	if err := g.write(map[string]any{
		"type":   "req",
		"id":     id,
		"method": method,
		"params": params,
	}); err != nil {
		return nil, fmt.Errorf("openclaw: send %s: %w", method, err)
	}

	var f *eventFrame
	select {
	case f = <-ch:
	case <-g.readerDone:
		// Reader мёртв, но ответ мог остаться в буфере: readLoop
		// раздаёт кадры до закрытия readerDone.
		select {
		case f = <-ch:
		default:
			return nil, g.deadErr()
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if f.OK == nil || !*f.OK {
		code, msg := "", ""
		if f.Error != nil {
			code, msg = f.Error.Code, f.Error.Message
		}
		return nil, fmt.Errorf("openclaw: %s failed: code=%s message=%s", method, code, msg)
	}
	return f.Payload, nil
}

// ---------------------------------------------------------------------------
// chatStream: pull-стрим ответа chat.send.
// ---------------------------------------------------------------------------

// streamItem — значение, переданное pump-горутиной потребителю.
type streamItem struct {
	chunk adapter.Chunk
	err   error
}

// chatStream адаптирует agent-события к adapter.Stream.
type chatStream struct {
	ch      chan streamItem
	ctx     context.Context
	cancel  context.CancelFunc
	closeCh chan struct{}
	once    sync.Once
	g       *gatewayConn
	sub     *agentSub
}

// pump отправляет chat.send, ждёт ack, затем Consumes agent-события
// до терминала, разрыва соединения или отмены.
func (s *chatStream) pump(reqID string, params map[string]any) {
	defer close(s.ch)
	defer s.sub.close()
	defer s.g.removeSub(s.sub)

	// 1. Регистрация waiters и отправка chat.send.
	ackCh := make(chan *eventFrame, 1)
	s.g.mu.Lock()
	if !s.g.alive() {
		s.g.mu.Unlock()
		s.sendItem(streamItem{err: s.g.deadErr()})
		return
	}
	s.g.waiters[reqID] = ackCh
	s.g.mu.Unlock()
	defer func() {
		s.g.mu.Lock()
		delete(s.g.waiters, reqID)
		s.g.mu.Unlock()
	}()

	if err := s.g.write(map[string]any{
		"type":   "req",
		"id":     reqID,
		"method": "chat.send",
		"params": params,
	}); err != nil {
		s.sendItem(streamItem{err: fmt.Errorf("openclaw: chat.send: %w", err)})
		return
	}

	// 2. Ожидаем ack.
	var res *eventFrame
	select {
	case res = <-ackCh:
	case <-s.g.readerDone:
		// Ответ мог остаться в буфере: readLoop раздаёт кадры
		// до закрытия readerDone.
		select {
		case res = <-ackCh:
		default:
			s.sendItem(streamItem{err: s.g.deadErr()})
			return
		}
	case <-s.closeCh:
		return
	case <-s.ctx.Done():
		return
	}
	if res.OK == nil || !*res.OK {
		code, msg := "", ""
		if res.Error != nil {
			code, msg = res.Error.Code, res.Error.Message
		}
		s.sendItem(streamItem{err: fmt.Errorf("openclaw: chat.send failed: code=%s message=%s", code, msg)})
		return
	}
	s.sub.setRunID(extractRunID(res.Payload))

	// 3. Consumes agent-событий до терминала.
	lastSeq := int64(-1)
	for {
		var f *eventFrame
		select {
		case f = <-s.sub.ch:
		case <-s.g.readerDone:
			// Reader мёртв, но события могли остаться в буфере:
			// readLoop раздаёт события до закрытия readerDone.
			select {
			case f = <-s.sub.ch:
			default:
				s.sendItem(streamItem{err: s.g.deadErr()})
				return
			}
		case <-s.closeCh:
			return
		case <-s.ctx.Done():
			return
		}

		var ev agentEvent
		if err := json.Unmarshal(f.Payload, &ev); err != nil {
			continue // битый кадр — пропускаем
		}

		// Фильтр по runId (если ack вернул runId и у события есть runId).
		if runID := s.sub.getRunID(); runID != "" && ev.RunID != "" && ev.RunID != runID {
			continue
		}

		// seq-монотонность: событие с seq не больше последнего — пропуск.
		// Равенство тоже отбрасывается (строже буквы брифа «меньше
		// последнего») — осознанная дедупликация повторов (ревью
		// Task 4 M2).
		seq := ev.Seq
		if seq == nil {
			seq = f.Seq
		}
		if seq != nil {
			if *seq <= lastSeq {
				continue
			}
			lastSeq = *seq
		}

		// Терминал: data.status/status ∈ {completed, failed, cancelled}.
		if st := eventStatus(ev); st != "" {
			switch st {
			case "completed":
				return // поток завершается io.EOF
			case "failed", "cancelled":
				msg := eventErrorMessage(ev)
				if msg == "" {
					msg = st
				}
				s.sendItem(streamItem{err: fmt.Errorf("openclaw: run %s: %s", st, msg)})
				return
			}
		}

		// События других stream (tool.*, lifecycle.*) без статуса игнорируем.
		if strings.HasPrefix(ev.Stream, "tool.") || strings.HasPrefix(ev.Stream, "lifecycle.") {
			continue
		}

		if text := eventText(ev.Data); text != "" {
			if !s.sendItem(streamItem{chunk: adapter.Chunk{Text: text}}) {
				return
			}
		}
	}
}

// sendItem передаёт элемент потребителю; false — стрим больше не читается.
func (s *chatStream) sendItem(it streamItem) bool {
	select {
	case s.ch <- it:
		return true
	case <-s.closeCh:
		return false
	case <-s.ctx.Done():
		return false
	}
}

// Recv блокирует до следующего чанка. Приоритет: явный Close, затем
// отмена контекста, затем канал. Нормальное завершение — io.EOF;
// после Close — ошибка.
func (s *chatStream) Recv() (adapter.Chunk, error) {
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

// Close отменяет стрим и разблокирует Recv. Идемпотентен.
func (s *chatStream) Close() error {
	s.cancel()
	s.sub.close()
	s.once.Do(func() { close(s.closeCh) })
	return nil
}

// ---------------------------------------------------------------------------
// Толерантный разбор payload'ов agent-событий и sessions.list.
// ---------------------------------------------------------------------------

// agentEvent — payload события agent (AgentEvent v1.0).
type agentEvent struct {
	RunID  string          `json:"runId"`
	Seq    *int64          `json:"seq"`
	Stream string          `json:"stream"`
	Ts     int64           `json:"ts"`
	Data   json.RawMessage `json:"data"`
	Status string          `json:"status"` // фолбэк верхнего уровня
}

// extractRunID ищет runId в payload ack: runId/id/run_id (строка или число).
func extractRunID(payload json.RawMessage) string {
	if len(payload) == 0 {
		return ""
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(payload, &m); err != nil {
		return ""
	}
	return firstNonEmptyString(m, "runId", "id", "run_id")
}

// eventText ищет текст дельты в data: text/delta/content — первое
// непустое строковое (или числовое) значение.
func eventText(data json.RawMessage) string {
	if len(data) == 0 {
		return ""
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return ""
	}
	return firstNonEmptyString(m, "text", "delta", "content")
}

// eventStatus возвращает терминальный статус: data.status, затем status
// верхнего уровня события.
func eventStatus(ev agentEvent) string {
	if len(ev.Data) > 0 {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(ev.Data, &m); err == nil {
			if s := rawStringValue(m["status"]); s != "" {
				return s
			}
		}
	}
	return ev.Status
}

// eventErrorMessage достаёт сообщение об ошибке из data (message/error).
func eventErrorMessage(ev agentEvent) string {
	if len(ev.Data) == 0 {
		return ""
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(ev.Data, &m); err != nil {
		return ""
	}
	return firstNonEmptyString(m, "message", "error")
}

// parseSessions разбирает payload sessions.list (массив или объект
// с массивом sessions/items/data) в []adapter.SessionInfo.
func parseSessions(payload json.RawMessage) ([]adapter.SessionInfo, error) {
	if len(payload) == 0 {
		return nil, errors.New("openclaw: sessions.list: empty payload")
	}
	arr, err := extractSessionArray(payload)
	if err != nil {
		return nil, err
	}
	out := make([]adapter.SessionInfo, 0, len(arr))
	for _, raw := range arr {
		if si, ok := mapSession(raw); ok {
			out = append(out, si)
		}
	}
	return out, nil
}

func extractSessionArray(payload json.RawMessage) ([]json.RawMessage, error) {
	var arr []json.RawMessage
	if err := json.Unmarshal(payload, &arr); err == nil {
		return arr, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(payload, &obj); err != nil {
		return nil, errors.New("openclaw: sessions.list: malformed payload")
	}
	for _, key := range []string{"sessions", "items", "data"} {
		if raw, ok := obj[key]; ok {
			if err := json.Unmarshal(raw, &arr); err == nil {
				return arr, nil
			}
		}
	}
	return nil, errors.New("openclaw: sessions.list: no session array in payload")
}

func mapSession(raw json.RawMessage) (adapter.SessionInfo, bool) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return adapter.SessionInfo{}, false
	}
	si := adapter.SessionInfo{
		ID:    firstNonEmptyString(m, "id", "key"),
		Title: firstNonEmptyString(m, "title", "label", "name"),
	}
	if ms, ok := firstNumber(m, "updatedAt", "updated_at"); ok {
		si.UpdatedAt = time.UnixMilli(int64(ms))
	}
	if si.ID == "" {
		return adapter.SessionInfo{}, false
	}
	return si, true
}

// rawStringValue приводит JSON-значение к строке (string или число).
// Числа приводятся намеренно (ревью Task 4 M1): бриф говорит о
// «строковых» значениях, но толерантность безопасна и не теряет данные;
// строгий режим отклонён, чтобы не выбросить числовые id сессий/runId.
func rawStringValue(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var n float64
	if err := json.Unmarshal(raw, &n); err == nil {
		return strconv.FormatFloat(n, 'f', -1, 64)
	}
	return ""
}

func firstNonEmptyString(m map[string]json.RawMessage, keys ...string) string {
	for _, k := range keys {
		if s := rawStringValue(m[k]); s != "" {
			return s
		}
	}
	return ""
}

func firstNumber(m map[string]json.RawMessage, keys ...string) (float64, bool) {
	for _, k := range keys {
		raw := m[k]
		if len(raw) == 0 {
			continue
		}
		var n float64
		if err := json.Unmarshal(raw, &n); err == nil {
			return n, true
		}
	}
	return 0, false
}
