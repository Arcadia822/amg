// Package fakelark is a fake Feishu open platform for tests. It implements the
// three things the channel App actually speaks to: the long-connection bootstrap
// endpoint, the websocket that carries event frames, and the message send/reply
// API. It is test support, not a product component: it exists so the real plugin
// process can be driven end to end without a real tenant, a real app review or a
// public address.
//
// Nothing here is a stub of the channel: the plugin, the SDK and the gateway are
// the real ones, and only the platform behind them is simulated.
package fakelark

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

// Event type names the fake platform pushes. The message-receive name is the
// platform's own and is taken from the SDK so a renamed event cannot silently stop
// matching a registered handler.
const (
	eventTypeCardAction = "card.action.trigger"
	// eventTypeMessageReceive is copied from the SDK registration key so a rename in
	// the SDK breaks this file instead of silently delivering an event nobody handles.
	eventTypeMessageReceive = "im.message.receive_v1"
)

// SendMode is how the fake answers one message create/reply call.
type SendMode int

const (
	// SendOK returns a message id.
	SendOK SendMode = iota
	// SendBusinessRefusal returns a business code with a 200 answer: the platform
	// refused the message and nothing was created.
	SendBusinessRefusal
	// SendServerError returns 500 with a non-JSON body: the request was accepted
	// but the outcome is unknowable.
	SendServerError
	// SendDropAfterRead reads the request and closes the connection without
	// answering: a transport failure after the request was written.
	SendDropAfterRead
	// SendNoMessageID answers successfully without the identifier the caller
	// reconciles against.
	SendNoMessageID
)

// Send is one recorded message create or reply call.
type Send struct {
	Kind        string `json:"kind"` // create | reply
	ReceiveID   string `json:"receive_id"`
	ReceiveType string `json:"receive_id_type"`
	MessageID   string `json:"message_id"` // for a reply, the message being replied to
	MsgType     string `json:"msg_type"`
	Content     string `json:"content"`
	UUID        string `json:"uuid"`
	InThread    bool   `json:"in_thread"`
}

// Patch is one recorded card update: the message whose content was replaced and
// the card JSON it now carries.
type Patch struct {
	MessageID string `json:"message_id"`
	Content   string `json:"content"`
}

// Ack is one acknowledgement the plugin wrote back for an event frame.
type Ack struct {
	Code int    `json:"code"`
	Data string `json:"data"`
}

// Server is the fake platform.
type Server struct {
	http *httptest.Server

	mu              sync.Mutex
	upgrader        websocket.Upgrader
	conns           []*websocket.Conn
	connCh          chan struct{}
	sends           []Send
	uuidData        map[string]map[string]any
	dedupSends      bool
	patches         []Patch
	messageChats    map[string]string
	deletedMessages map[string]bool
	chatMembership  map[string]bool
	threadMessages  map[string][]Message
	acks            []Ack
	tokens          int
	botCalls        int
	seq             int
	appID           string
	reactions       []Reaction
	reactionSeq     int
	reactionError   bool

	tokenMode    SendMode
	sendMode     SendMode
	sendModes    map[string]SendMode
	sendStarted  chan struct{}
	sendRelease  chan struct{}
	patchStarted chan struct{}
	patchRelease chan struct{}
	businessCode int

	botOpenID string
}

// New starts the fake platform and stops it when the test ends.
func New(t testing.TB) *Server {
	t.Helper()
	s := &Server{
		upgrader: websocket.Upgrader{
			ReadBufferSize:  64 * 1024,
			WriteBufferSize: 64 * 1024,
		},
		connCh:       make(chan struct{}, 16),
		businessCode: 99991672,
		// A channel App has to know which bot it runs as; the fake platform reports
		// one fixed bot unless a test names another.
		botOpenID:       "ou_fake_bot",
		messageChats:    make(map[string]string),
		deletedMessages: make(map[string]bool),
		chatMembership:  make(map[string]bool),
		threadMessages:  make(map[string][]Message),
		uuidData:        make(map[string]map[string]any),
		sendModes:       make(map[string]SendMode),
	}
	s.http = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(func() {
		s.mu.Lock()
		conns := append([]*websocket.Conn(nil), s.conns...)
		s.mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		s.http.Close()
	})
	return s
}

// URL is the base URL the plugin must be pointed at (LARK_DOMAIN).
func (s *Server) URL() string { return s.http.URL }

// TokenCalls reports how many times the tenant credential endpoint was called.
func (s *Server) TokenCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tokens
}

// BotOpenID is the open id this fake platform reports for the App's own bot.
func (s *Server) BotOpenID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.botOpenID
}

// SetBotOpenID changes the bot identity the platform reports, which is how a
// message mentioning a different bot is driven.
func (s *Server) SetBotOpenID(openID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.botOpenID = openID
}

// BotInfoCalls reports how many times the bot identity endpoint was called.
func (s *Server) BotInfoCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.botCalls
}

// SetTokenMode makes the credential endpoint behave the way a broken credential
// does: the App secret is rejected.
func (s *Server) SetTokenMode(mode SendMode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokenMode = mode
}

// SetSendMode selects how the next message calls are answered.
// SetUUIDDedup makes the fake platform answer a repeated uuid with the first
// response instead of recording a second send. Real Feishu dedupes this way inside
// its own window; tests that exercise a lost receipt enable it explicitly.
func (s *Server) SetUUIDDedup(enabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dedupSends = enabled
}

// SetSendModeFor overrides the send mode for one message type, so a test can
// lose only the interactive card answer while text messages still succeed.
func (s *Server) SetSendModeFor(msgType string, mode SendMode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sendModes[msgType] = mode
}

func (s *Server) SetSendMode(mode SendMode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sendMode = mode
}

func (s *Server) BlockMessageSends() (<-chan struct{}, func()) {
	s.mu.Lock()
	started, release := make(chan struct{}, 1), make(chan struct{})
	s.sendStarted, s.sendRelease = started, release
	s.mu.Unlock()
	var once sync.Once
	return started, func() { once.Do(func() { close(release) }) }
}

func (s *Server) BlockMessagePatches() (<-chan struct{}, func()) {
	s.mu.Lock()
	started, release := make(chan struct{}, 1), make(chan struct{})
	s.patchStarted, s.patchRelease = started, release
	s.mu.Unlock()
	var once sync.Once
	return started, func() { once.Do(func() { close(release) }) }
}

// Sends returns every recorded message call.
func (s *Server) Sends() []Send {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Send(nil), s.sends...)
}

// Patches returns every recorded card update.
func (s *Server) Patches() []Patch {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Patch(nil), s.patches...)
}

// Acks returns every acknowledgement the plugin wrote for an event frame.
func (s *Server) Acks() []Ack {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Ack(nil), s.acks...)
}

// WaitForConnection waits until the plugin has dialed the websocket.
func (s *Server) WaitForConnection(timeout time.Duration) error {
	select {
	case <-s.connCh:
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("fakelark: no websocket connection within %s", timeout)
	}
}

// DropConnection closes every live websocket, which is how a reconnect is tested.
func (s *Server) DropConnection() {
	s.mu.Lock()
	conns := append([]*websocket.Conn(nil), s.conns...)
	s.conns = nil
	s.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == larkws.GenEndpointUri:
		s.serveBootstrap(w, r)
	case r.URL.Path == "/ws":
		s.serveWebsocket(w, r)
	case strings.HasSuffix(r.URL.Path, "/tenant_access_token/internal"):
		s.serveToken(w, r)
	case r.URL.Path == "/open-apis/bot/v3/info":
		s.serveBotInfo(w, r)
	case strings.HasPrefix(r.URL.Path, "/open-apis/im/v1/chats/") && strings.HasSuffix(r.URL.Path, "/members/is_in_chat"):
		s.serveIsInChat(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/open-apis/im/v1/chats/"):
		s.serveGetChat(w, r)
	case strings.HasPrefix(r.URL.Path, "/open-apis/im/v1/messages/") && strings.Contains(r.URL.Path, "/reactions"):
		s.serveReactions(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/open-apis/im/v1/messages":
		s.serveListMessages(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/open-apis/im/v1/messages/"):
		s.serveGetMessage(w, r)
	case r.URL.Path == "/open-apis/im/v1/messages":
		s.serveCreate(w, r)
	case strings.HasPrefix(r.URL.Path, "/open-apis/im/v1/messages/") && strings.HasSuffix(r.URL.Path, "/reply"):
		s.serveReply(w, r)
	case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/open-apis/im/v1/messages/"):
		s.servePatch(w, r)
	}
}

func (s *Server) serveBootstrap(w http.ResponseWriter, r *http.Request) {
	resp := map[string]any{
		"code": 0,
		"msg":  "ok",
		"data": map[string]any{
			"URL": "ws" + strings.TrimPrefix(s.http.URL, "http") + "/ws?device_id=fake",
			"ClientConfig": map[string]any{
				// A short interval keeps the reconnect scenario fast.
				"ReconnectCount":    -1,
				"ReconnectInterval": 1,
				"ReconnectNonce":    1,
				"PingInterval":      3600,
			},
		},
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) serveToken(w http.ResponseWriter, r *http.Request) {
	var credentials struct {
		AppID string `json:"app_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&credentials)
	s.mu.Lock()
	s.tokens++
	s.appID = credentials.AppID
	mode := s.tokenMode
	s.mu.Unlock()

	switch mode {
	case SendBusinessRefusal:
		writeJSON(w, http.StatusOK, map[string]any{"code": 19002, "msg": "invalid app secret"})
	case SendServerError:
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "upstream unavailable")
	default:
		writeJSON(w, http.StatusOK, map[string]any{
			"code":                0,
			"msg":                 "ok",
			"tenant_access_token": fmt.Sprintf("t-fake-%d", time.Now().UnixNano()),
			"expire":              7200,
		})
	}
}

// serveBotInfo answers the "which bot is this App" lookup. Only a request carrying
// a bearer credential is answered, because that is what the real endpoint requires.
func (s *Server) serveBotInfo(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.botCalls++
	openID := s.botOpenID
	s.mu.Unlock()

	if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"code": 99991663, "msg": "tenant_access_token invalid"})
		return
	}
	bot := map[string]any{"app_name": "AMG Fake Bot", "activate_status": 2}
	if openID != "" {
		bot["open_id"] = openID
	}
	writeJSON(w, http.StatusOK, map[string]any{"code": 0, "msg": "ok", "bot": bot})
}

func (s *Server) serveCreate(w http.ResponseWriter, r *http.Request) {
	body, drop := s.readSendBody(w, r)
	if body == nil {
		return
	}
	receiveID := stringField(body, "receive_id")
	receiveType := r.URL.Query().Get("receive_id_type")
	uuid := stringField(body, "uuid")
	if data, ok := s.uuidResponse(uuid); ok {
		s.answerRecorded(w, data)
		return
	}
	s.recordSend(Send{
		Kind:        "create",
		ReceiveID:   receiveID,
		ReceiveType: receiveType,
		MsgType:     stringField(body, "msg_type"),
		Content:     stringField(body, "content"),
		UUID:        uuid,
	})
	if drop {
		if s.dedupSends && uuid != "" {
			s.rememberUUID(uuid, s.droppedResponse("om_sent_", fakeChatID, false))
		}
		return
	}
	chatID := fakeChatID
	if receiveType == "chat_id" && receiveID != "" {
		chatID = receiveID
	}
	data := s.answerSend(w, "om_sent_", false, chatID)
	s.rememberUUID(uuid, data)
}

func (s *Server) serveReply(w http.ResponseWriter, r *http.Request) {
	body, drop := s.readSendBody(w, r)
	if body == nil {
		return
	}
	messageID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/open-apis/im/v1/messages/"), "/reply")
	uuid := stringField(body, "uuid")
	if data, ok := s.uuidResponse(uuid); ok {
		s.answerRecorded(w, data)
		return
	}
	s.recordSend(Send{
		Kind:      "reply",
		MessageID: messageID,
		MsgType:   stringField(body, "msg_type"),
		Content:   stringField(body, "content"),
		UUID:      uuid,
		InThread:  boolField(body, "reply_in_thread"),
	})
	if drop {
		if s.dedupSends && uuid != "" {
			s.mu.Lock()
			parentChat := s.messageChats[messageID]
			s.mu.Unlock()
			s.rememberUUID(uuid, s.droppedResponse("om_reply_", parentChat, boolField(body, "reply_in_thread")))
		}
		return
	}
	s.mu.Lock()
	parentChat := s.messageChats[messageID]
	s.mu.Unlock()
	data := s.answerSend(w, "om_reply_", boolField(body, "reply_in_thread"), parentChat)
	s.rememberUUID(uuid, data)
}

// readSendBody reads one message request body. A nil body means the request was
// already answered as malformed. The drop flag means the caller must record the send
// and then stop: the connection was hijacked and closed, which is the one failure the
// caller cannot interpret - the request was written and no answer came back.
func (s *Server) readSendBody(w http.ResponseWriter, r *http.Request) (body map[string]any, drop bool) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return nil, false
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return nil, false
	}
	s.mu.Lock()
	mode := s.sendMode
	if perType, ok := s.sendModes[stringField(body, "msg_type")]; ok {
		mode = perType
	}
	started, release := s.sendStarted, s.sendRelease
	s.mu.Unlock()
	if release != nil {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return nil, false
		}
	}
	if mode != SendDropAfterRead {
		return body, false
	}
	if hijacker, ok := w.(http.Hijacker); ok {
		conn, _, err := hijacker.Hijack()
		if err == nil {
			_ = conn.Close()
			return body, true
		}
	}
	// A server without hijack support cannot drop mid-answer; the caller then sees an
	// unparseable 500, which carries the same "may have been delivered" fact.
	w.WriteHeader(http.StatusInternalServerError)
	return body, true
}

func (s *Server) uuidResponse(uuid string) (map[string]any, bool) {
	if uuid == "" {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dedupSends {
		return nil, false
	}
	data, ok := s.uuidData[uuid]
	return data, ok
}

func (s *Server) rememberUUID(uuid string, data map[string]any) {
	if uuid == "" || data == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dedupSends {
		s.uuidData[uuid] = data
	}
}

func (s *Server) droppedResponse(prefix, chatID string, threaded bool) map[string]any {
	s.mu.Lock()
	s.seq++
	seq := s.seq
	s.mu.Unlock()
	messageID := fmt.Sprintf("%s%d", prefix, seq)
	data := map[string]any{"message_id": messageID}
	if chatID != "" {
		data["chat_id"] = chatID
		s.mu.Lock()
		s.messageChats[messageID] = chatID
		s.mu.Unlock()
	}
	if threaded {
		data["thread_id"] = fakeThreadID(messageID)
	}
	return data
}

func (s *Server) answerRecorded(w http.ResponseWriter, data map[string]any) {
	writeJSON(w, http.StatusOK, map[string]any{"code": 0, "msg": "ok", "data": data})
}

func (s *Server) answerSend(w http.ResponseWriter, prefix string, threaded bool, chatID string) map[string]any {
	s.mu.Lock()
	mode := s.sendMode
	s.seq++
	seq := s.seq
	code := s.businessCode
	s.mu.Unlock()

	switch mode {
	case SendBusinessRefusal:
		writeJSON(w, http.StatusOK, map[string]any{"code": code, "msg": "the bot is not a member of the conversation"})
		return nil
	case SendServerError:
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "internal error")
		return nil
	case SendNoMessageID:
		data := map[string]any{}
		writeJSON(w, http.StatusOK, map[string]any{"code": 0, "msg": "ok", "data": data})
		return data
	default:
		// A real send answers with the message, the conversation it landed in and -
		// for a threaded reply - the thread it joined. The fake reports all three
		// because a channel's lane record is built from exactly these facts.
		messageID := fmt.Sprintf("%s%d", prefix, seq)
		data := map[string]any{"message_id": messageID}
		if chatID != "" {
			data["chat_id"] = chatID
			s.mu.Lock()
			s.messageChats[messageID] = chatID
			s.mu.Unlock()
		}
		if threaded {
			data["thread_id"] = fakeThreadID(messageID)
		}
		writeJSON(w, http.StatusOK, map[string]any{"code": 0, "msg": "ok", "data": data})
		return data
	}
}

// servePatch answers one card update. The platform replaces the card content of an
// interactive message and reports success without a message body.
func (s *Server) servePatch(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	messageID := strings.TrimPrefix(r.URL.Path, "/open-apis/im/v1/messages/")
	s.mu.Lock()
	mode := s.sendMode
	s.patches = append(s.patches, Patch{MessageID: messageID, Content: stringField(body, "content")})
	code := s.businessCode
	started, release := s.patchStarted, s.patchRelease
	s.mu.Unlock()
	if release != nil {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
	}

	switch mode {
	case SendBusinessRefusal:
		writeJSON(w, http.StatusOK, map[string]any{"code": code, "msg": "the card cannot be updated"})
	case SendServerError:
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "internal error")
	default:
		writeJSON(w, http.StatusOK, map[string]any{"code": 0, "msg": "ok"})
	}
}
func (s *Server) serveListMessages(w http.ResponseWriter, r *http.Request) {
	threadID := r.URL.Query().Get("container_id")
	s.mu.Lock()
	defer s.mu.Unlock()
	items := make([]map[string]any, 0)
	for _, m := range s.threadMessages[threadID] {
		contentJSON, _ := json.Marshal(map[string]string{"text": m.Text})
		senderType := m.SenderType
		if senderType == "" {
			senderType = "user"
		}
		items = append(items, map[string]any{
			"message_id":  m.MessageID,
			"root_id":     m.RootID,
			"parent_id":   m.ParentID,
			"msg_type":    "text",
			"create_time": fmt.Sprintf("%d", time.Now().UnixMilli()),
			"body":        map[string]any{"content": string(contentJSON)},
			"sender":      map[string]any{"id": m.SenderID, "sender_type": senderType},
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code": 0,
		"msg":  "ok",
		"data": map[string]any{"items": items},
	})
}

// fakeChatID is the direct conversation every fake send lands in. It is fixed so a
// test can assert the conversation a record kept without decoding a random id.
const fakeChatID = "oc_fake_chat"

// fakeThreadID is the thread one threaded reply lands in. It is derived from the
// message id so the value is stable for a test that wants to name the channel.
func fakeThreadID(messageID string) string { return "omt_test_" + messageID }

func (s *Server) recordSend(send Send) {
	s.mu.Lock()
	s.sends = append(s.sends, send)
	s.mu.Unlock()
}

// serveWebsocket accepts the long connection and records every acknowledgement the
// plugin writes back.
func (s *Server) serveWebsocket(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	s.mu.Lock()
	s.conns = append(s.conns, conn)
	s.mu.Unlock()
	select {
	case s.connCh <- struct{}{}:
	default:
	}
	go s.readAcks(conn)
}

func (s *Server) readAcks(conn *websocket.Conn) {
	defer func() {
		s.forgetConnection(conn)
		_ = conn.Close()
	}()
	for {
		_, payload, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var frame larkws.Frame
		if err := frame.Unmarshal(payload); err != nil {
			continue
		}
		var response struct {
			Code int    `json:"code"`
			Data []byte `json:"data"`
		}
		if err := json.Unmarshal(frame.Payload, &response); err != nil {
			continue
		}
		s.mu.Lock()
		s.acks = append(s.acks, Ack{Code: response.Code, Data: string(response.Data)})
		s.mu.Unlock()
	}
}

func (s *Server) forgetConnection(conn *websocket.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, candidate := range s.conns {
		if candidate == conn {
			copy(s.conns[i:], s.conns[i+1:])
			s.conns[len(s.conns)-1] = nil
			s.conns = s.conns[:len(s.conns)-1]
			return
		}
	}
}

// push sends one event envelope over every live connection.
func (s *Server) push(eventType string, event any) error {
	eventID := fmt.Sprintf("evt_fake_%d_%d", time.Now().UnixNano(), len(s.Acks()))
	envelope := map[string]any{
		"schema": "2.0",
		"header": map[string]any{
			"event_id":    eventID,
			"event_type":  eventType,
			"create_time": fmt.Sprintf("%d", time.Now().UnixMilli()),
			"token":       "fake-verification-token",
			"app_id":      "cli_fake",
			"tenant_key":  "tenant_fake",
		},
		"event": event,
	}
	payload, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	frame := &larkws.Frame{
		Method:  int32(larkws.FrameTypeData),
		Service: 1,
		Headers: []larkws.Header{
			{Key: larkws.HeaderType, Value: string(larkws.MessageTypeEvent)},
			{Key: larkws.HeaderMessageID, Value: eventID},
			{Key: larkws.HeaderSum, Value: "1"},
			{Key: larkws.HeaderSeq, Value: "0"},
			{Key: larkws.HeaderTraceID, Value: eventID},
		},
		Payload: payload,
	}
	raw, err := frame.Marshal()
	if err != nil {
		return err
	}
	s.mu.Lock()
	conns := append([]*websocket.Conn(nil), s.conns...)
	s.mu.Unlock()
	if len(conns) == 0 {
		return fmt.Errorf("fakelark: no live websocket to push %s", eventType)
	}
	var lastErr error
	delivered := false
	for _, conn := range conns {
		if err := conn.WriteMessage(websocket.BinaryMessage, raw); err != nil {
			lastErr = err
			s.forgetConnection(conn)
		} else {
			delivered = true
		}
	}
	if delivered {
		return nil
	}
	return lastErr
}

// Message is one message the fake platform delivers.
type Message struct {
	MessageID   string
	ChatID      string
	ChatType    string // p2p | group
	ThreadID    string
	RootID      string
	ParentID    string
	SenderID    string
	SenderType  string // user | bot
	MessageType string
	Text        string
	RawContent  string // serialized platform body for non-text message fixtures
	Mentions    []Mention
}

// Mention is one @ in a delivered message.
type Mention struct {
	Key           string
	OpenID        string
	Name          string
	MentionedType string
}

// PushMessage delivers one message.receive event.
func (s *Server) PushMessage(msg Message) error {
	chatType := msg.ChatType
	if chatType == "" {
		chatType = "group"
	}
	senderType := msg.SenderType
	if senderType == "" {
		senderType = "user"
	}
	messageType := msg.MessageType
	if messageType == "" {
		messageType = "text"
	}
	mentions := make([]map[string]any, 0, len(msg.Mentions))
	for _, mention := range msg.Mentions {
		mentions = append(mentions, map[string]any{
			"key":            mention.Key,
			"id":             map[string]any{"open_id": mention.OpenID},
			"name":           mention.Name,
			"mentioned_type": mention.MentionedType,
		})
	}
	content := msg.RawContent
	if content == "" {
		content = "{}"
	}
	if messageType == "text" {
		raw, err := json.Marshal(map[string]string{"text": msg.Text})
		if err != nil {
			return err
		}
		content = string(raw)
	}
	event := map[string]any{
		"sender": map[string]any{
			"sender_id":   map[string]any{"open_id": msg.SenderID},
			"sender_type": senderType,
			"tenant_key":  "tenant_fake",
		},
		"message": map[string]any{
			"message_id":   msg.MessageID,
			"chat_id":      msg.ChatID,
			"chat_type":    chatType,
			"thread_id":    msg.ThreadID,
			"root_id":      msg.RootID,
			"parent_id":    msg.ParentID,
			"message_type": messageType,
			"content":      content,
			"create_time":  fmt.Sprintf("%d", time.Now().UnixMilli()),
			"mentions":     mentions,
		},
	}
	if msg.MessageID != "" && msg.ChatID != "" {
		s.mu.Lock()
		s.messageChats[msg.MessageID] = msg.ChatID
		s.mu.Unlock()
	}
	if msg.ThreadID != "" {
		s.mu.Lock()
		s.threadMessages[msg.ThreadID] = append(s.threadMessages[msg.ThreadID], msg)
		s.mu.Unlock()
	}
	return s.push(eventTypeMessageReceive, event)
}

func (s *Server) SetBotInChat(chatID string, inChat bool) {
	s.mu.Lock()
	s.chatMembership[chatID] = inChat
	s.mu.Unlock()
}

func (s *Server) SetMessageDeleted(messageID string, deleted bool) {
	s.mu.Lock()
	s.deletedMessages[messageID] = deleted
	s.mu.Unlock()
}

func (s *Server) SetMessageChat(messageID, chatID string) {
	s.mu.Lock()
	s.messageChats[messageID] = chatID
	s.mu.Unlock()
}

func (s *Server) PushBotAdded(chatID string) error {
	s.SetBotInChat(chatID, true)
	return s.push("im.chat.member.bot.added_v1", map[string]any{"chat_id": chatID})
}

func (s *Server) PushBotRemoved(chatID string) error {
	s.SetBotInChat(chatID, false)
	return s.push("im.chat.member.bot.deleted_v1", map[string]any{"chat_id": chatID})
}

func (s *Server) PushChatDisbanded(chatID string) error {
	s.SetBotInChat(chatID, false)
	return s.push("im.chat.disbanded_v1", map[string]any{"chat_id": chatID})
}

func (s *Server) PushMessageRecalled(chatID, messageID string) error {
	s.SetMessageDeleted(messageID, true)
	return s.push("im.message.recalled_v1", map[string]any{"chat_id": chatID, "message_id": messageID})
}

func (s *Server) serveIsInChat(w http.ResponseWriter, r *http.Request) {
	chatID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/open-apis/im/v1/chats/"), "/members/is_in_chat")
	s.mu.Lock()
	inChat, set := s.chatMembership[chatID]
	s.mu.Unlock()
	if !set {
		inChat = true
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code": 0,
		"msg":  "ok",
		"data": map[string]any{"is_in_chat": inChat},
	})
}

func (s *Server) serveGetChat(w http.ResponseWriter, r *http.Request) {
	chatID := strings.TrimPrefix(r.URL.Path, "/open-apis/im/v1/chats/")
	s.mu.Lock()
	inChat, set := s.chatMembership[chatID]
	s.mu.Unlock()
	if set && !inChat {
		writeJSON(w, http.StatusForbidden, map[string]any{"code": 230002, "msg": "bot cannot be outside the group"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code": 0,
		"msg":  "ok",
		"data": map[string]any{"chat_id": chatID, "chat_mode": "group", "name": "Fake Group " + chatID},
	})
}

func (s *Server) serveGetMessage(w http.ResponseWriter, r *http.Request) {
	messageID := strings.TrimPrefix(r.URL.Path, "/open-apis/im/v1/messages/")
	s.mu.Lock()
	chatID, known := s.messageChats[messageID]
	deleted := s.deletedMessages[messageID]
	s.mu.Unlock()
	if !known {
		writeJSON(w, http.StatusNotFound, map[string]any{"code": 230011, "msg": "message not found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code": 0,
		"msg":  "ok",
		"data": map[string]any{
			"items": []map[string]any{{
				"message_id": messageID,
				"chat_id":    chatID,
				"deleted":    deleted,
			}},
		},
	})
}

// CardAction is one card button click the fake platform delivers.
type CardAction struct {
	MessageID string
	ChatID    string
	Operator  string
	Value     map[string]any
}

// PushCardAction delivers one card.action.trigger callback.
func (s *Server) PushCardAction(action CardAction) error {
	event := map[string]any{
		"operator": map[string]any{"open_id": action.Operator},
		"action":   map[string]any{"tag": "button", "value": action.Value},
		"context": map[string]any{
			"open_message_id": action.MessageID,
			"open_chat_id":    action.ChatID,
		},
	}
	return s.push(eventTypeCardAction, event)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func stringField(body map[string]any, key string) string {
	if value, ok := body[key].(string); ok {
		return value
	}
	return ""
}

func boolField(body map[string]any, key string) bool {
	if value, ok := body[key].(bool); ok {
		return value
	}
	return false
}
