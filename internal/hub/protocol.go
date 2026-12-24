package hub

import "time"

// Frozen WebSocket protocol between hearth clients (CLI, mobile) and the
// daemon. All messages are JSON; the "type" field selects the message.
//
// The field names below are the contract for Task 6 (CLI) and Task 7
// (daemon main) and MUST NOT change without a protocol revision.
//
// Client -> Server (decoded via the envelope union below):
//
//	pair{code,device_name}
//	auth{token}
//	agents.list{req_id}
//	chat.send{req_id,agent,text,session_id?}
//	sessions.list{req_id,agent}
//	devices.list{req_id}          (owner only)
//	device.revoke{req_id,device_id} (owner enforced by pairing.Revoke)
//	history.sessions{req_id,agent}                  (rev v1.1, phase 4: store history)
//	history.messages{req_id,session_id,limit?}      (rev v1.1, phase 4: store transcript)
//	task.stop{req_id,agent,session_id}              (Hearth v1, stage 5: stop the task)
//	approval.respond{req_id,agent,session_id,prompt_id,execution_generation,choice}
//	clarify.respond{req_id,agent,session_id,prompt_id,execution_generation,answer}
//
// Server -> Client:
//
//	pair.ok{device_id,token,role}
//	pair.err{error}
//	auth.ok{device_id,role}
//	auth.err{error}               (error:"unauthorized" before auth.ok)
//	agents.list{req_id,agents:[{id,name,status}]}
//	chat.delta{req_id,session_id,text}
//	chat.done{req_id,session_id}
//	chat.err{req_id,error}
//	sessions.list{req_id,sessions:[{id,title,updated_at}]}
//	devices.list{req_id,devices:[{id,name,role,created_at,revoked}]}
//	device.revoke.ok{req_id}
//	device.revoke.err{error}
//	server.url{url}
//	tunnel.url{url}             (phase-3 task 4: public tunnel URL)
//	history.sessions{req_id,agent,sessions:[{id,title,created_at}]}   (rev v1.1)
//	history.messages{req_id,session_id,messages:[{role,text,created_at}]} (rev v1.1)
//	history.err{req_id,error}                        (rev v1.1: store read failure)
//	task.ok{req_id,session_id}                      (Hearth v1, stage 5)
//	task.err{req_id,error}
//	prompt.ok{req_id,session_id,prompt_id}
//	prompt.err{req_id,error}
//	approval.request{session_id,prompt_id,execution_generation,command,description,choices}
//	clarify.request{session_id,prompt_id,execution_generation,question,choices,multi_select}
//	approval.settled{session_id,prompt_id,execution_generation}
//	clarify.settled{session_id,prompt_id,execution_generation}

// Message type strings (both directions; inbound and outbound types with
// the same name, e.g. agents.list, share the constant).
const (
	// Inbound.
	msgPair            = "pair"
	msgAuth            = "auth"
	msgAgentsList      = "agents.list"
	msgChatSend        = "chat.send"
	msgSessionsList    = "sessions.list"
	msgDevicesList     = "devices.list"
	msgDeviceRevoke    = "device.revoke"
	msgHistorySessions = "history.sessions"
	msgHistoryMessages = "history.messages"
	// Hearth v1, stage 5: runtime task control.
	msgTaskStop        = "task.stop"
	msgApprovalRespond = "approval.respond"
	msgClarifyRespond  = "clarify.respond"

	// Outbound.
	msgPairOK          = "pair.ok"
	msgPairErr         = "pair.err"
	msgAuthOK          = "auth.ok"
	msgAuthErr         = "auth.err"
	msgChatDelta       = "chat.delta"
	msgChatDone        = "chat.done"
	msgChatErr         = "chat.err"
	msgDeviceRevokeOK  = "device.revoke.ok"
	msgDeviceRevokeErr = "device.revoke.err"
	msgServerURL       = "server.url"
	msgTunnelURL       = "tunnel.url"
	msgHistoryErr      = "history.err"
	// Hearth v1, stage 5: control acks and forwarded gateway events.
	msgTaskOK          = "task.ok"
	msgTaskErr         = "task.err"
	msgPromptOK        = "prompt.ok"
	msgPromptErr       = "prompt.err"
	msgApprovalRequest = "approval.request"
	msgApprovalSettled = "approval.settled"
	msgClarifyRequest  = "clarify.request"
	msgClarifySettled  = "clarify.settled"
)

// envelope is the union of all inbound message fields; the "type" field
// selects which fields are meaningful for a given message.
type envelope struct {
	Type       string `json:"type"`
	Code       string `json:"code"`
	DeviceName string `json:"device_name"`
	Token      string `json:"token"`
	ReqID      string `json:"req_id"`
	Agent      string `json:"agent"`
	Text       string `json:"text"`
	SessionID  string `json:"session_id"`
	DeviceID   string `json:"device_id"`
	// Limit is history.messages only: <= 0 means all messages.
	Limit int `json:"limit"`
	// Hearth v1, stage 5: approval/clarify response fields.
	PromptID   string `json:"prompt_id"`
	Generation int    `json:"execution_generation"`
	Choice     string `json:"choice"`
	Answer     string `json:"answer"`
}

// pairOKMsg is sent after a successful pair: the plaintext token is
// returned here exactly once and never logged by the daemon.
type pairOKMsg struct {
	Type     string `json:"type"`
	DeviceID string `json:"device_id"`
	Token    string `json:"token"`
	Role     string `json:"role"`
}

// pairErrMsg reports a pair failure with a clear human-readable text.
type pairErrMsg struct {
	Type  string `json:"type"`
	Error string `json:"error"`
}

// authOKMsg is sent after a successful auth; role comes from the device.
type authOKMsg struct {
	Type     string `json:"type"`
	DeviceID string `json:"device_id"`
	Role     string `json:"role"`
}

// authErrMsg reports an auth failure. Before auth.ok the error is always
// "unauthorized" for any message other than pair/auth.
type authErrMsg struct {
	Type  string `json:"type"`
	Error string `json:"error"`
}

// agentDTO is one entry of agents.list.
type agentDTO struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Status string `json:"status"`
}

// agentsListOutMsg answers agents.list.
type agentsListOutMsg struct {
	Type   string     `json:"type"`
	ReqID  string     `json:"req_id"`
	Agents []agentDTO `json:"agents"`
}

// chatDeltaMsg carries one chunk of the agent reply, in order.
type chatDeltaMsg struct {
	Type      string `json:"type"`
	ReqID     string `json:"req_id"`
	SessionID string `json:"session_id"`
	Text      string `json:"text"`
}

// chatDoneMsg terminates a successful chat stream.
type chatDoneMsg struct {
	Type      string `json:"type"`
	ReqID     string `json:"req_id"`
	SessionID string `json:"session_id"`
}

// chatErrMsg reports a chat failure (unknown agent, agent error, ...).
type chatErrMsg struct {
	Type  string `json:"type"`
	ReqID string `json:"req_id"`
	Error string `json:"error"`
}

// sessionDTO is one entry of sessions.list (agent-side session view).
type sessionDTO struct {
	ID        string    `json:"id"`
	Title     string    `json:"title"`
	UpdatedAt time.Time `json:"updated_at"`
}

// sessionsListOutMsg answers sessions.list.
type sessionsListOutMsg struct {
	Type     string       `json:"type"`
	ReqID    string       `json:"req_id"`
	Sessions []sessionDTO `json:"sessions"`
}

// deviceDTO is one entry of devices.list. CreatedAt is currently always
// null: store.Device does not track creation time yet (phase-1 limitation,
// the field name is frozen for a future store extension).
type deviceDTO struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	Role      string     `json:"role"`
	CreatedAt *time.Time `json:"created_at"`
	Revoked   bool       `json:"revoked"`
}

// devicesListOutMsg answers devices.list (owner only).
type devicesListOutMsg struct {
	Type    string      `json:"type"`
	ReqID   string      `json:"req_id"`
	Devices []deviceDTO `json:"devices"`
}

// deviceRevokeOKMsg confirms a successful device.revoke.
type deviceRevokeOKMsg struct {
	Type  string `json:"type"`
	ReqID string `json:"req_id"`
}

// deviceRevokeErrMsg reports a revoke failure (not owner, owner protected,
// unknown device).
type deviceRevokeErrMsg struct {
	Type  string `json:"type"`
	Error string `json:"error"`
}

// serverURLMsg broadcasts the daemon's WebSocket URL (phase-3 stub; in
// phase 1 it is sent to all authenticated connections on BroadcastURL).
type serverURLMsg struct {
	Type string `json:"type"`
	URL  string `json:"url"`
}

// tunnelURLMsg carries the daemon's public tunnel URL (phase-3 task 4).
// Sent to all authenticated connections on BroadcastTunnelURL whenever
// the trycloudflare URL changes, so clients learn the current address
// (paired with the LAN UDP beacon).
type tunnelURLMsg struct {
	Type string `json:"type"`
	URL  string `json:"url"`
}

// historySessionDTO is one entry of history.sessions (hub store history,
// not the agent-side session view returned by sessions.list).
type historySessionDTO struct {
	ID        string `json:"id"`
	Title     string `json:"title"`
	CreatedAt string `json:"created_at"` // RFC3339
}

// historySessionsOutMsg answers history.sessions. An unknown agent yields
// an empty list, not an error: the store simply has no sessions.
type historySessionsOutMsg struct {
	Type     string              `json:"type"`
	ReqID    string              `json:"req_id"`
	Agent    string              `json:"agent"`
	Sessions []historySessionDTO `json:"sessions"`
}

// historyMessageDTO is one entry of a session transcript.
type historyMessageDTO struct {
	Role      string `json:"role"`
	Text      string `json:"text"`
	CreatedAt string `json:"created_at"` // RFC3339
}

// historyMessagesOutMsg answers history.messages. An unknown session
// yields an empty list, not an error.
type historyMessagesOutMsg struct {
	Type      string              `json:"type"`
	ReqID     string              `json:"req_id"`
	SessionID string              `json:"session_id"`
	Messages  []historyMessageDTO `json:"messages"`
}

// historyErrMsg reports a history read failure (store error). Reserved
// for store failures; unknown agent/session are empty lists instead.
type historyErrMsg struct {
	Type  string `json:"type"`
	ReqID string `json:"req_id"`
	Error string `json:"error"`
}

// --- Hearth v1, stage 5: runtime task control ---

// taskOKMsg confirms a successful task.stop.
type taskOKMsg struct {
	Type      string `json:"type"`
	ReqID     string `json:"req_id"`
	SessionID string `json:"session_id"`
}

// taskErrMsg reports a task.stop failure (unknown agent, agent without
// TaskControl support, agent error).
type taskErrMsg struct {
	Type  string `json:"type"`
	ReqID string `json:"req_id"`
	Error string `json:"error"`
}

// promptOKMsg confirms a successful approval.respond or clarify.respond.
type promptOKMsg struct {
	Type      string `json:"type"`
	ReqID     string `json:"req_id"`
	SessionID string `json:"session_id"`
	PromptID  string `json:"prompt_id"`
}

// promptErrMsg reports an approval/clarify response failure.
type promptErrMsg struct {
	Type  string `json:"type"`
	ReqID string `json:"req_id"`
	Error string `json:"error"`
}

// approvalRequestMsg forwards a pending approval prompt published by the
// agent gateway mid-turn. Control messages carry no req_id: they belong to
// the session's turn, not to one chat.send.
type approvalRequestMsg struct {
	Type        string   `json:"type"`
	SessionID   string   `json:"session_id"`
	PromptID    string   `json:"prompt_id"`
	Generation  int      `json:"execution_generation"`
	Command     string   `json:"command"`
	Description string   `json:"description"`
	Choices     []string `json:"choices"`
}

// clarifyRequestMsg forwards a pending clarification question published by
// the agent gateway mid-turn.
type clarifyRequestMsg struct {
	Type        string   `json:"type"`
	SessionID   string   `json:"session_id"`
	PromptID    string   `json:"prompt_id"`
	Generation  int      `json:"execution_generation"`
	Question    string   `json:"question"`
	Choices     []string `json:"choices"`
	MultiSelect bool     `json:"multi_select"`
}

// controlSettledMsg reports that an approval or clarify prompt was
// resolved (by any viewer of the session) or timed out.
type controlSettledMsg struct {
	Type       string `json:"type"`
	SessionID  string `json:"session_id"`
	PromptID   string `json:"prompt_id"`
	Generation int    `json:"execution_generation"`
}
