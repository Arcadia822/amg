package smokelib

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// persistent rules and real harness launches
// ---------------------------------------------------------------------------

func pollUntil(deadline time.Time, interval time.Duration, probe func() (bool, string)) (bool, string) {
	last := "no probe result"
	for {
		ok, detail := probe()
		if ok {
			return true, detail
		}
		last = detail
		if !time.Now().Before(deadline) {
			return false, last
		}
		time.Sleep(interval)
	}
}

// tail keeps at most the last max bytes of s.
func tail(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[len(s)-max:]
}

// ompInstruction is the controlled instruction for the durable new-session
// launch. Like the tool-created fixture's instruction it begins with a bounded
// wait for the release file the runner owns, so the unread badge this launch
// raises is observed before that session's own read of the event clears it. The
// acknowledgement target is the named Inbox channel the runner created for it.
func ompInstruction(targetAddress, gate string) string {
	return fmt.Sprintf("受控验证：不要修改任何文件、不要写入用户工作区，只做下面三步。"+
		"第一步先在 Bash 里运行这条有界等待命令，等验证方创建释放文件 %s 之后再继续（最多等 %d 秒，文件出现即继续；如果这条命令无法运行就直接进入第二步）：%s；"+
		"第二步必须真实调用 amg_open 工具，event_id 使用上文给出的 Event ID，并确认返回的 state.seen 为 true；"+
		"第三步调用 amg_send 工具，format 为 amg.message.v1，content 为 amg-omp-ack，target 为 %s；随后直接结束本轮并停止。",
		gate, int(notifyGateWait.Seconds()), notifyGateWaitCommand(gate), targetAddress)
}

// ---------------------------------------------------------------------------
// unified subscriptions and real harness launches
// ---------------------------------------------------------------------------

// unconfirmedAll records every named check as not confirmed, so a broken
// prerequisite never silently drops the checks that depend on it.
func (r *runner) unconfirmedAll(reason string, names ...string) {
	for _, name := range names {
		r.unconfirmed(name, reason)
	}
}

// awaitTerminalTrigger polls until the trigger for one event and subscription
// reaches a terminal status and returns the last observed row.
func (r *runner) awaitTerminalTrigger(e *env, owner, eventID, subscriptionID string, timeout time.Duration) (wireTrigger, string) {
	var last wireTrigger
	_, detail := pollUntil(time.Now().Add(timeout), 500*time.Millisecond, func() (bool, string) {
		triggers, err := e.uiTriggers(owner)
		if err != nil {
			return false, "read triggers: " + err.Error()
		}
		trigger, found := triggerFor(triggers, eventID, subscriptionID)
		if !found {
			return false, "the matching subscription produced no trigger record for this event yet"
		}
		last = trigger
		if trigger.Status == "" || trigger.Status == "launching" || trigger.Status == "pending" {
			return false, "trigger still " + trigger.Status
		}
		return true, fmt.Sprintf("status=%s error=%s session=%s", trigger.Status, trigger.Error, trigger.SessionID)
	})
	return last, detail
}

// triggerReceiptPresent reports whether a trigger row carries the Runtime's own
// creation receipt: the runtime-side session reference and the interaction entry the
// Runtime returned for the session it created. The wire spells a receipt that has not
// been written yet as an empty or null entry, so both facts must be recorded on the
// row before this trigger's native handles can be derived from it.
func triggerReceiptPresent(trigger wireTrigger) bool {
	if strings.TrimSpace(trigger.RuntimeSessionRef) == "" {
		return false
	}
	entry := strings.TrimSpace(string(trigger.Entry))
	return entry != "" && entry != "null"
}

// awaitStartedTrigger polls until the trigger reports a started session with an
// authoritative session id AND the Runtime's own creation receipt, or reaches a
// terminal failure.
//
// The two facts are recorded by different authorities at different times. The Harness
// registration that establishes 'started' and the row's session id commits as soon as
// the launched session registers itself, while the creation receipt is written when
// the Runtime's create call returns - later, because the Runtime natively confirms
// the session before it answers. Core records both facts on the one row and never
// lets the late receipt downgrade the started state, so a started row without a
// receipt is a transient state, not a final one. A sample taken between the two facts
// would carry a session with no returned entry, and the returned entry is the only
// source of this session's native handles: the wait therefore continues until the
// receipt is on the row too. A receipt that never arrives is not waited out silently
// - the checks below report the missing entry from the incomplete row explicitly.
func (r *runner) awaitStartedTrigger(e *env, owner, eventID, subscriptionID string, timeout time.Duration) (wireTrigger, string) {
	var last wireTrigger
	_, detail := pollUntil(time.Now().Add(timeout), time.Second, func() (bool, string) {
		triggers, err := e.uiTriggers(owner)
		if err != nil {
			return false, "read triggers: " + err.Error()
		}
		trigger, found := triggerFor(triggers, eventID, subscriptionID)
		if !found {
			return false, "no trigger record for the matching subscription yet"
		}
		last = trigger
		if trigger.Status == "launching" || trigger.Status == "pending" {
			return false, "trigger still " + trigger.Status
		}
		if trigger.Status != "started" {
			return true, fmt.Sprintf("status=%s error=%s", trigger.Status, trigger.Error)
		}
		if trigger.SessionID == "" {
			return false, "started trigger has no authoritative session id yet"
		}
		if !triggerReceiptPresent(trigger) {
			return false, fmt.Sprintf("status=started session=%s still awaits the Runtime's creation receipt (entry bytes=%d)",
				trigger.SessionID, len(trigger.Entry))
		}
		return true, fmt.Sprintf("status=started session=%s entry bytes=%d runtime_session_ref=%s",
			trigger.SessionID, len(trigger.Entry), trigger.RuntimeSessionRef)
	})
	return last, detail
}

// sessionVisible reports whether the launched session is registered with the
// gateway as a session.
func (e *env) sessionVisible(id string) bool {
	if id == "" {
		return false
	}
	subs, err := e.uiSubscribers()
	if err != nil {
		return false
	}
	for _, sub := range subs {
		if sub.ID == id && sub.Kind == "session" {
			return true
		}
	}
	return false
}

// sessionStatus returns the recorded status of one session.
func (e *env) sessionStatus(id string) string {
	subs, err := e.uiSubscribers()
	if err != nil {
		return ""
	}
	for _, sub := range subs {
		if sub.ID == id {
			return sub.Status
		}
	}
	return ""
}

// nativeInputProof is what one Runtime-created session's own native transcript
// proves about the initial input that session received.
type nativeInputProof struct {
	Entry            string
	Missing          []string
	EventIDCount     int
	InstructionCount int
	ReadCommand      []string
	GetCommand       []string
	Agent            string
	Shape            string
	Transport        string
	Transcript       string
	CaptureError     string
}

// refMatchesAgent reports whether the Runtime's own session reference and the
// entry it returned describe the same native session. A provider that reports only
// one of the two is proven by the one it reports; two references that name
// different sessions are not something this program may paper over.
func refMatchesAgent(trigger wireTrigger, agent string) bool {
	ref := strings.TrimSpace(trigger.RuntimeSessionRef)
	return ref == "" || agent == "" || strings.Contains(ref, agent)
}

// containsFolded reports whether haystack carries needle once every run of
// whitespace is collapsed to one space. The native entry frames the input body, and
// framing may re-wrap or re-indent a line without changing the text the model read.
func containsFolded(haystack, needle string) bool {
	fold := func(value string) string { return strings.Join(strings.Fields(value), " ") }
	return strings.Contains(fold(haystack), fold(needle))
}

// nativeInputChecks proves one native initial user entry against the trigger: the
// entry must carry the event id, the event summary and the full configured
// instruction, and the instruction must appear in that entry exactly once, so a
// second injection is visible instead of averaged away.
func nativeInputChecks(entry string, summary wireSummary, eventID, instruction string) ([]string, int, int) {
	missing := []string{}
	idCount := strings.Count(entry, eventID)
	if idCount == 0 {
		missing = append(missing, "the event id "+eventID)
	}
	if summary.Title != "" && !containsFolded(entry, summary.Title) {
		missing = append(missing, "the event summary title")
	}
	if summary.Body != "" && !containsFolded(entry, summary.Body) {
		missing = append(missing, "the event summary body")
	}
	instructionCount := 0
	if instruction != "" {
		instructionCount = strings.Count(entry, instruction)
		if instructionCount == 0 {
			missing = append(missing, "the configured instruction")
		}
	}
	return missing, idCount, instructionCount
}

// awaitNativeInitialInput polls the Runtime-created session's own native transcript
// until its initial user entry carries the configured input, then proves the input
// from that entry alone. The transcript is resolved through this trigger's own
// returned entry and Runtime session reference - never through a shared workspace
// directory and never through the newest file in one - so another run's session
// can never be credited here. The input must arrive in the entry the native agent
// actually received: a file path, an argv element or a journal summary is a
// delivery instruction, not delivery, so a launch that hands the input over
// through none of those is reported as missing proof instead of passing. The
// caller has already awaited the Runtime's creation receipt on this trigger's own
// row, so the native handles come from the entry and reference the Runtime
// returned for this session, and the session is read only after that receipt,
// because the provider's own automatic native prompt lands after the session is
// created.
func (r *runner) awaitNativeInitialInput(e *env, trigger wireTrigger, summary wireSummary, eventID, instruction string, timeout time.Duration) (nativeInputProof, string) {
	proof := nativeInputProof{}
	readCmd, getCmd, agent, shape, transport, refErr := e.nativeSessionRefs(trigger)
	proof.ReadCommand, proof.GetCommand, proof.Agent, proof.Shape = readCmd, getCmd, agent, string(shape)
	proof.Transport = string(transport.Kind)
	if refErr != nil {
		proof.Missing = []string{"the entry the Runtime returned for the created session"}
		proof.CaptureError = refErr.Error()
		return proof, refErr.Error()
	}
	_, detail := pollUntil(time.Now().Add(timeout), 2*time.Second, func() (bool, string) {
		path, raw, err := nativeTranscript(getCmd, agent, shape, transport, 20*time.Second)
		if err != nil {
			return false, "resolve the native transcript of " + agent + ": " + err.Error()
		}
		proof.Transcript = path
		entry, err := nativeInitialInput(raw)
		if err != nil {
			return false, "read the native transcript of " + agent + ": " + err.Error()
		}
		if entry == "" {
			return false, "the native transcript of " + agent + " has no initial user entry yet"
		}
		proof.Entry = entry
		proof.Missing, proof.EventIDCount, proof.InstructionCount = nativeInputChecks(entry, summary, eventID, instruction)
		// The entry carries the whole input in one record, so the delivery is
		// unambiguous as soon as both the event id and the instruction are in it:
		// a wrong count or a missing summary is then reported at once instead of
		// being waited out.
		return proof.EventIDCount >= 1 && proof.InstructionCount >= 1,
			fmt.Sprintf("entry=%d bytes event_id=%d instruction=%d missing=%v", len(entry), proof.EventIDCount, proof.InstructionCount, proof.Missing)
	})
	if proof.Entry == "" && len(proof.Missing) == 0 {
		proof.Missing = []string{"the initial user entry of " + agent + "'s own native transcript (no entry was observed within " + timeout.String() + ")"}
	}
	return proof, detail
}

// launchedSessionState polls the launched session for its unread badge and its
// notification for one event. wantNotify also requires the notification to be
// present, which only a caller whose session is still gated by its own release
// file can assert: reading an event deletes its notification, so a caller that
// reads before releasing the gate knows the notification existed.
func (r *runner) launchedSessionState(e *env, session, app, eventID string, wantUnread int, wantNotify bool, timeout time.Duration) (int, bool, string) {
	unread := -1
	notified := false
	_, detail := pollUntil(time.Now().Add(timeout), 500*time.Millisecond, func() (bool, string) {
		badges, err := e.uiBadges(session)
		if err != nil {
			return false, "read badges: " + err.Error()
		}
		unread, _ = badgeFor(badges, app)
		notifications, err := e.uiNotifications(session)
		if err != nil {
			return false, "read notifications: " + err.Error()
		}
		_, notified = notificationFor(notifications, eventID)
		return unread == wantUnread && (!wantNotify || notified), fmt.Sprintf("unread=%d notified=%v", unread, notified)
	})
	return unread, notified, detail
}

// releaseNotifyGate releases the gate one launched fixture waits on, over the
// transport that session's own transcript is read through, and reports what it
// did. It is called once the state that session's first read destroys has been
// observed, and it is attempted whenever the trigger names a session, so no path
// after a launch leaves a fixture waiting on a gate nobody watches.
func (r *runner) releaseNotifyGate(e *env, trigger wireTrigger, gate string) string {
	if trigger.SessionID == "" {
		return "no launched session waits on the notify gate"
	}
	_, _, _, _, transport, transportErr := e.nativeSessionRefs(trigger)
	if transportErr != nil {
		return "the notify gate could not be released: " + transportErr.Error()
	}
	if err := transport.ReleaseFile(gate, 20*time.Second); err != nil {
		return "the notify gate could not be released: " + err.Error()
	}
	return "released " + gate + " over the " + string(transport.Kind) + " transport"
}

// awaitSeen polls until the launched session marked the event seen through a
// real amg_open call.
func (r *runner) awaitSeen(e *env, session, eventID string, timeout time.Duration) (bool, string) {
	seen := false
	_, detail := pollUntil(time.Now().Add(timeout), 2*time.Second, func() (bool, string) {
		read, err := e.uiDetail(session, eventID)
		if err != nil {
			return false, "read launched-session detail: " + err.Error()
		}
		seen = read.State.Seen
		if !seen {
			return false, "the launched session has not read the event through amg_open yet"
		}
		return true, "seen=true"
	})
	return seen, detail
}

// setupEqual compares two setup snapshots, including the inherited args.
func setupEqual(a, b *wireSetup) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Harness == b.Harness && a.Workspace == b.Workspace &&
		a.Instruction == b.Instruction && reflect.DeepEqual(a.Args, b.Args)
}

// unifiedChecks are the caller-visible subscription guarantees that need no
// model launch.
var unifiedChecks = []string{
	"subscription.defaults_in_session_silent",
	"subscription.invalid_setup_rejected",
	"subscription.plugin_binding_bounds_setup",
	"subscription.discovery_by_owner",
	"subscription.cancel_owner_checks",
	"subscription.ended_caller_cannot_manage",
	"subscription.unified_wire_shape",
}

// unifiedContext carries the identities and records that the unified
// subscription checks share.
type unifiedContext struct {
	ownerAgent   string
	otherAgent   string
	sessOne      string
	sessTwo      string
	sessOther    string
	boundSession string
	inSessionID  string
	newSessionID string
}

// checkUnifiedSubscriptions proves the caller-visible unified contract without
// starting any model: defaults, invalid setup rejection, plugin binding,
// discovery by stable identity, cancellation ownership and the wire shape.
func (r *runner) checkUnifiedSubscriptions(e *env, f *fixture) {
	if !r.group("subscription.unified") {
		return
	}
	ctx := &unifiedContext{
		ownerAgent:   "smoke-uni-agent",
		otherAgent:   "smoke-uni-other-agent",
		sessOne:      "smoke-uni-sess-1",
		sessTwo:      "smoke-uni-sess-2",
		sessOther:    "smoke-uni-sess-3",
		boundSession: "smoke-uni-sess-bound",
	}
	for _, agent := range []struct{ id, title string }{
		{ctx.ownerAgent, "Smoke unified owner agent"},
		{ctx.otherAgent, "Smoke unified other agent"},
	} {
		settings, err := json.Marshal(map[string]any{
			"title":    agent.title,
			"settings": map[string]any{"harness": "omp", "workspace": e.ompWS, "args": []string{}},
		})
		if err == nil {
			_, err = e.cli("agent", "set", agent.id, "--url", e.gw.url, "--json", string(settings))
		}
		if err != nil {
			r.unconfirmedAll("amg agent set "+agent.id+" failed: "+err.Error(), unifiedChecks...)
			return
		}
	}
	// Two sessions of the same stable identity, one foreign session, and one
	// plugin-bound session whose registered context the gateway enforces.
	for _, session := range []struct {
		id, title, owner, harness string
		bound                     bool
	}{
		{ctx.sessOne, "Unified session one", ctx.ownerAgent, "omp", false},
		{ctx.sessTwo, "Unified session two", ctx.ownerAgent, "omp", false},
		{ctx.sessOther, "Unified foreign session", ctx.otherAgent, "omp", false},
		{ctx.boundSession, "Unified bound session", ctx.ownerAgent, e.runtime.harness, true},
	} {
		if _, err := e.registerOwnedSession(session.id, session.title, session.owner, session.harness, e.workspace, session.bound); err != nil {
			r.unconfirmedAll("register "+session.id+" failed: "+err.Error(), unifiedChecks...)
			return
		}
	}
	r.checkUnifiedDefaults(e, ctx)
	r.checkUnifiedInvalidSetup(e, ctx)
	// Everything below creates a new-session snapshot, which names the Runtime
	// that owns session creation; without a registered Runtime those checks
	// cannot be verified and say so instead of guessing.
	if e.runtime.id == "" {
		r.unconfirmedAll(runtimePrereqReason,
			"subscription.plugin_binding_bounds_setup",
			"subscription.discovery_by_owner",
			"subscription.cancel_owner_checks",
			"subscription.unified_wire_shape")
		r.checkUnifiedEndedCaller(e, ctx)
		return
	}
	r.checkUnifiedBinding(e, ctx)
	r.checkUnifiedDiscovery(e, ctx)
	r.checkUnifiedCancel(e, ctx)
	r.checkUnifiedEndedCaller(e, ctx)
	r.checkUnifiedWireShape(e, ctx)
}

// checkUnifiedDefaults proves the documented defaults: app plus channel alone is
// a silent in-session subscription owned by the calling session. The channel is a
// named Inbox the caller creates, so the receive carries that Inbox's token while
// the argument surface stays app plus channel alone; the probe is a one-way send
// from another session to the same address.
func (r *runner) checkUnifiedDefaults(e *env, ctx *unifiedContext) {
	const name = "subscription.defaults_in_session_silent"
	inbox, inboxErr := r.createNamedInbox(e, ctx.sessOne, "Unified defaults Inbox")
	if inboxErr != nil {
		r.fail(name, "amg_inbox_create for the defaults probe failed: "+inboxErr.Error(), nil)
		return
	}
	address := inbox.Channel
	sub, err := e.subscribeNamedInbox(ctx.sessOne, inbox, false)
	if err != nil {
		r.fail(name, "amg_subscribe with only app and channel failed: "+err.Error(), map[string]any{"inbox": inbox.evidence()})
		return
	}
	ctx.inSessionID = sub.ID
	evidence := map[string]any{"subscription": sub, "inbox": inbox.evidence()}
	switch {
	case sub.Mode != modeInSession:
		r.fail(name, fmt.Sprintf("omitting mode must default to %s, got %q", modeInSession, sub.Mode), evidence)
		return
	case sub.EnableNotify:
		r.fail(name, "omitting enable-notify must default to false, the record reports a notification flag", evidence)
		return
	case sub.OwnerID != ctx.sessOne || sub.CreatedBySessionID != ctx.sessOne:
		r.fail(name, fmt.Sprintf("an in-session subscription must belong to the caller (owner=%q created_by=%q caller=%q)",
			sub.OwnerID, sub.CreatedBySessionID, ctx.sessOne), evidence)
		return
	case sub.App != "inbox" || sub.Channel != address:
		r.fail(name, fmt.Sprintf("the record did not keep app=%q channel=%q", sub.App, sub.Channel), evidence)
		return
	}
	event, err := e.sendMessage(ctx.sessOther, map[string]any{"format": "amg.message.v1", "target": address, "content": "unified default probe"})
	if err != nil {
		r.fail(name, "publish the named-Inbox probe: "+err.Error(), evidence)
		return
	}
	delivered, deliveryProbe := false, "no read"
	if event.ID != "" {
		_, deliveryProbe = pollUntil(time.Now().Add(20*time.Second), 200*time.Millisecond, func() (bool, string) {
			page, err := e.receiveNamedInbox(ctx.sessOne, inbox, 50)
			if err != nil {
				return false, "read the named Inbox: " + err.Error()
			}
			_, ok := findEvent(page, event.ID)
			if !ok {
				return false, "the subscription has not delivered the event yet"
			}
			return true, "delivered"
		})
	}
	page, pageErr := e.receiveNamedInbox(ctx.sessOne, inbox, 50)
	delivered = pageErr == nil && hasEvent(page, event.ID)
	badges, badgeErr := e.appBadges(ctx.sessOne)
	unread, _ := badgeFor(badges, "inbox")
	notifications, notifErr := e.uiNotifications(ctx.sessOne)
	_, notified := notificationFor(notifications, event.ID)
	evidence["event_id"] = event.ID
	evidence["delivered"] = delivered
	evidence["delivery_probe"] = deliveryProbe
	evidence["unread"] = unread
	evidence["notified"] = notified
	evidence["probe_errors"] = errText(pageErr) + errText(badgeErr) + errText(notifErr)
	switch {
	case evidence["probe_errors"].(string) != "":
		r.fail(name, "read the receiving session state: "+evidence["probe_errors"].(string), evidence)
	case !delivered:
		r.fail(name, "the default in-session subscription did not receive the named-Inbox event", evidence)
	case unread != 1:
		r.fail(name, fmt.Sprintf("a silent subscription must accumulate exactly one unread event, got %d", unread), evidence)
	case notified:
		r.fail(name, "the default silent subscription raised a notification", evidence)
	default:
		r.pass(name,
			"amg_subscribe with only app and channel defaulted to a silent in-session subscription owned by the caller: one unread badge and no notification", evidence)
	}
}

// checkUnifiedInvalidSetup proves the rejected mode/setup/field combinations
// and that a rejected request never persists a record.
func (r *runner) checkUnifiedInvalidSetup(e *env, ctx *unifiedContext) {
	const name = "subscription.invalid_setup_rejected"
	before, err := e.allSubscriptions("")
	if err != nil {
		r.fail(name, "read subscriptions: "+err.Error(), nil)
		return
	}
	validSetup := setupArg(e.runtime.id, e.runtime.harness, e.ompWS, "invalid combination probe")
	type setupCase struct {
		label string
		args  map[string]any
	}
	cases := []setupCase{
		{"in-session with new-session-setup", map[string]any{subscribeAppArg: "linear", subscribeSetupArg: validSetup}},
		{"new-session without setup", map[string]any{subscribeAppArg: "linear", subscribeModeArg: modeNewSession}},
		{"setup without instruction", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: map[string]any{"runtime": e.runtime.id, "harness": e.runtime.harness, "workspace": e.ompWS},
		}},
		{"setup with empty instruction", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: setupArg(e.runtime.id, e.runtime.harness, e.ompWS, ""),
		}},
		{"setup with args", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: map[string]any{"runtime": e.runtime.id, "harness": e.runtime.harness, "workspace": e.ompWS, "instruction": "args are not a model input", "args": []string{"--flag"}},
		}},
		{"new-session with a channel", func() map[string]any {
			args := newSessionArgs("linear", nil, e.runtime.id, e.runtime.harness, e.ompWS, "channel is in-session only", false)
			args[subscribeChannelArg] = "uni.nope.>"
			return args
		}()},
		{"new-session with behaviors", func() map[string]any {
			args := newSessionArgs("linear", nil, e.runtime.id, e.runtime.harness, e.ompWS, "behaviors are in-session only", false)
			args[subscribeBehaviorsArg] = []string{"slack_forward"}
			return args
		}()},
		{"unknown mode", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: "side-session", subscribeSetupArg: validSetup,
		}},
		{"setup without runtime", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: setupArgWithoutRuntime(e.runtime.harness, e.ompWS, "runtime is required"),
		}},
		{"unregistered runtime", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: setupArg("smoke-rt-absent", e.runtime.harness, e.ompWS, "unregistered runtime"),
		}},
		{"unknown app", map[string]any{subscribeAppArg: "not-an-app", subscribeFiltersArg: []any{eqCondition("type", "x")}}},
	}
	// A harness outside the Runtime's own declaration is only checkable while the
	// Runtime declares harnesses; nothing is invented when it declares none.
	if len(e.runtime.declared) > 0 {
		cases = append(cases, setupCase{"harness the runtime does not declare", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: setupArg(e.runtime.id, "smoke-harness-undeclared", e.ompWS, "undeclared harness"),
		}})
	}
	rejections := map[string]string{}
	for _, tc := range cases {
		rejections[tc.label] = e.toolErrorText(ctx.sessOne, "amg_subscribe", tc.args)
	}
	after, readErr := e.allSubscriptions("")
	accepted := []string{}
	for _, tc := range cases {
		if rejections[tc.label] == "" {
			accepted = append(accepted, tc.label)
		}
	}
	evidence := map[string]any{
		"rejections": rejections,
		"accepted":   accepted,
		"before":     len(before),
		"after":      len(after),
	}
	switch {
	case readErr != nil:
		r.fail(name, "re-read subscriptions: "+readErr.Error(), evidence)
	case len(accepted) > 0:
		r.fail(name, "invalid subscribe requests were accepted: "+strings.Join(accepted, ", "), evidence)
	case len(after) != len(before):
		r.fail(name, fmt.Sprintf("a rejected request changed the subscription count %d -> %d", len(before), len(after)), evidence)
	default:
		r.pass(name, fmt.Sprintf("all %d invalid mode/setup/field combinations were rejected without persisting a record", len(cases)), evidence)
	}
}

// checkUnifiedBinding proves that a plugin-bound session may only use its own
// registered harness/workspace for a new-session subscription.
func (r *runner) checkUnifiedBinding(e *env, ctx *unifiedContext) {
	const name = "subscription.plugin_binding_bounds_setup"
	filters := []any{eqCondition("data.action", "remove")}
	instruction := "smoke: plugin bound new-session setup"

	// The bound session owns its execution context: the setup must restate the
	// harness the Runtime that owns the launch actually declares, and an override of
	// it must be refused.
	overrideHarness := "pi"
	if overrideHarness == e.runtime.harness {
		overrideHarness = "codex"
	}
	before, err := e.allSubscriptions("")
	if err != nil {
		r.fail(name, "read subscriptions: "+err.Error(), nil)
		return
	}
	// The setup matches the registered context, so it is accepted and resolved to
	// that context; no event matches this filter during the run, so the probe never
	// starts a model.
	sub, err := e.subscribe(ctx.boundSession, newSessionArgs("linear", filters, e.runtime.id, e.runtime.harness, e.workspace, instruction, false))
	if err != nil {
		r.fail(name, "a setup matching the bound harness/workspace was rejected: "+err.Error(), nil)
		return
	}
	ctx.newSessionID = sub.ID
	harnessOverride := e.toolErrorText(ctx.boundSession, "amg_subscribe",
		newSessionArgs("linear", filters, e.runtime.id, overrideHarness, e.workspace, instruction, false))
	workspaceOverride := e.toolErrorText(ctx.boundSession, "amg_subscribe",
		newSessionArgs("linear", filters, e.runtime.id, e.runtime.harness, e.ompWS, instruction, false))
	after, readErr := e.allSubscriptions("")
	evidence := map[string]any{
		"subscription":       sub,
		"harness_override":   harnessOverride,
		"workspace_override": workspaceOverride,
		"before":             len(before),
		"after":              len(after),
	}
	switch {
	case readErr != nil:
		r.fail(name, "re-read subscriptions: "+readErr.Error(), evidence)
	case sub.Mode != modeNewSession || sub.OwnerID != ctx.ownerAgent:
		r.fail(name, fmt.Sprintf("the bound session's new-session subscription is mode=%q owner=%q", sub.Mode, sub.OwnerID), evidence)
	case !setupEqual(sub.NewSessionSetup, &wireSetup{Runtime: e.runtime.id, Harness: e.runtime.harness, Workspace: e.workspace, Instruction: instruction}):
		r.fail(name, fmt.Sprintf("the bound setup did not resolve to the registered context: %+v", sub.NewSessionSetup), evidence)
	case harnessOverride == "":
		r.fail(name, "a harness override of the bound context was accepted", evidence)
	case workspaceOverride == "":
		r.fail(name, "a workspace override of the bound context was accepted", evidence)
	case len(after) != len(before)+1:
		r.fail(name, fmt.Sprintf("the refused overrides changed the subscription count %d -> %d", len(before), len(after)), evidence)
	default:
		r.pass(name,
			"a plugin-bound session created a new-session subscription from its registered harness/workspace and both overrides were refused without persisting anything", evidence)
	}
}

// checkUnifiedDiscovery proves that a stable identity discovers its persistent
// subscriptions from any of its sessions while foreign callers see nothing.
func (r *runner) checkUnifiedDiscovery(e *env, ctx *unifiedContext) {
	const name = "subscription.discovery_by_owner"
	if ctx.inSessionID == "" || ctx.newSessionID == "" {
		r.unconfirmed(name, "the probe subscriptions were not created")
		return
	}
	creator, creatorErr := e.toolSubscriptions(ctx.sessOne)
	sameOwner, sameErr := e.toolSubscriptions(ctx.sessTwo)
	foreign, foreignErr := e.toolSubscriptions(ctx.sessOther)
	ownerList, ownerErr := e.allSubscriptions(ctx.ownerAgent)
	otherList, otherErr := e.allSubscriptions(ctx.otherAgent)
	evidence := map[string]any{
		"creator_visible":    subscriptionIDs(creator),
		"same_owner_visible": subscriptionIDs(sameOwner),
		"foreign_visible":    subscriptionIDs(foreign),
		"owner_filtered":     subscriptionIDs(ownerList),
		"other_filtered":     subscriptionIDs(otherList),
		"read_errors":        errText(creatorErr) + errText(sameErr) + errText(foreignErr) + errText(ownerErr) + errText(otherErr),
	}
	switch {
	case creatorErr != nil || sameErr != nil || foreignErr != nil || ownerErr != nil || otherErr != nil:
		r.fail(name, "reading subscriptions failed: "+evidence["read_errors"].(string), evidence)
	case !subscriptionHas(creator, ctx.inSessionID) || !subscriptionHas(creator, ctx.newSessionID):
		r.fail(name, "the creating session cannot manage both its in-session subscription and its identity's persistent subscription", evidence)
	case !subscriptionHas(sameOwner, ctx.newSessionID):
		r.fail(name, "a later session of the same stable identity cannot discover the persistent subscription", evidence)
	case subscriptionHas(sameOwner, ctx.inSessionID):
		r.fail(name, "a later session of the same identity is offered another session's in-session subscription", evidence)
	case subscriptionHas(foreign, ctx.newSessionID) || subscriptionHas(foreign, ctx.inSessionID):
		r.fail(name, "a foreign identity is offered another owner's subscriptions", evidence)
	case !subscriptionHas(ownerList, ctx.newSessionID) || subscriptionHas(otherList, ctx.newSessionID):
		r.fail(name, "the admin owner_id filter does not scope the management list by owner", evidence)
	default:
		r.pass(name,
			"the persistent subscription is discoverable by any session of its stable identity, invisible to a foreign identity, and the admin list scopes by owner_id", evidence)
	}
}

// checkUnifiedCancel proves the cancellation ownership rules for both modes and
// that a cancelled subscription performs no future action.
func (r *runner) checkUnifiedCancel(e *env, ctx *unifiedContext) {
	const name = "subscription.cancel_owner_checks"
	if ctx.inSessionID == "" || ctx.newSessionID == "" {
		r.unconfirmed(name, "the probe subscriptions were not created")
		return
	}
	unknownText := e.toolErrorText(ctx.sessTwo, "amg_unsubscribe", map[string]any{subscribeIDArg: "smoke-uni-missing"})
	foreignNewText := e.toolErrorText(ctx.sessOther, "amg_unsubscribe", map[string]any{subscribeIDArg: ctx.newSessionID})
	foreignInSessionText := e.toolErrorText(ctx.sessOther, "amg_unsubscribe", map[string]any{subscribeIDArg: ctx.inSessionID})
	otherSessionInSessionText := e.toolErrorText(ctx.sessTwo, "amg_unsubscribe", map[string]any{subscribeIDArg: ctx.inSessionID})
	// The same stable identity, in a later session, may cancel the persistent
	// row; only the creating session may cancel its own in-session row.
	ownerCancel := e.unsubscribe(ctx.sessTwo, ctx.newSessionID)
	creatorCancel := e.unsubscribe(ctx.sessOne, ctx.inSessionID)
	_, persistentFound, persistentGoneErr := e.subscriptionByID(ctx.newSessionID)
	_, inSessionFound, inSessionGoneErr := e.subscriptionByID(ctx.inSessionID)
	evidence := map[string]any{
		"unknown_id":               unknownText,
		"foreign_new_session":      foreignNewText,
		"foreign_in_session":       foreignInSessionText,
		"other_session_in_session": otherSessionInSessionText,
		"owner_cancel_error":       errText(ownerCancel),
		"creator_cancel_error":     errText(creatorCancel),
		"persistent_still_listed":  persistentFound,
		"in_session_still_listed":  inSessionFound,
		"read_errors":              errText(persistentGoneErr) + errText(inSessionGoneErr),
	}
	switch {
	case unknownText == "":
		r.fail(name, "an unknown subscription id was accepted", evidence)
		return
	case foreignNewText == "" || foreignInSessionText == "" || otherSessionInSessionText == "":
		r.fail(name, "a caller that is not the owner or creator cancelled a subscription", evidence)
		return
	case ownerCancel != nil:
		r.fail(name, "a later session of the same stable identity could not cancel the persistent subscription: "+ownerCancel.Error(), evidence)
		return
	case creatorCancel != nil:
		r.fail(name, "the creating session could not cancel its own in-session subscription: "+creatorCancel.Error(), evidence)
		return
	case persistentGoneErr != nil || inSessionGoneErr != nil:
		r.fail(name, "re-read the cancelled subscriptions: "+evidence["read_errors"].(string), evidence)
		return
	case persistentFound || inSessionFound:
		r.fail(name, "a cancelled subscription is still listed by the management route", evidence)
		return
	}
	// A cancelled persistent subscription must not launch. The in-session probe
	// watches the staging App: registration already auto-subscribes the session's
	// Inbox address, so only the staging App proves a cancelled rule stops
	// delivering, and a staged inbound request wakes nothing.
	probe, probeErr := e.subscribe(ctx.boundSession,
		newSessionArgs("linear", []any{eqCondition("data.action", "remove")}, e.runtime.id, e.runtime.harness, e.workspace, "smoke: cancelled probe", false))
	if probeErr != nil {
		r.fail(name, "create the cancellation probe subscription: "+probeErr.Error(), evidence)
		return
	}
	probeCancel := e.unsubscribe(ctx.sessTwo, probe.ID)
	stagingSub, stagingSubErr := e.subscribe(ctx.sessOne, map[string]any{subscribeAppArg: "unrecognized"})
	stagingCancel := e.unsubscribe(ctx.sessOne, stagingSub.ID)
	event, _, _, ingestErr := e.postWebhook(
		linearPayload("remove", "Issue", "lin-uuid-uni", "TACO-UNI", "Unified cancellation probe", "TACO", "started"),
		linearHeaders("smoke-lin-uni-cancel"))
	staged, _, _, stagedErr := e.postWebhook(map[string]any{"cancelled-probe": true}, nil)
	time.Sleep(2 * time.Second)
	triggers, triggersErr := e.uiTriggers(ctx.ownerAgent)
	_, launched := triggerFor(triggers, event.ID, ctx.newSessionID)
	_, probeLaunched := triggerFor(triggers, event.ID, probe.ID)
	page, pageErr := e.appEvents(ctx.sessOne, "unrecognized", "")
	delivered := hasEvent(page, staged.ID)
	evidence["probe_cancel_error"] = errText(probeCancel)
	evidence["staging_sub_error"] = errText(stagingSubErr)
	evidence["staging_cancel_error"] = errText(stagingCancel)
	evidence["event_id"] = event.ID
	evidence["cancelled_launch"] = launched
	evidence["probe_launch"] = probeLaunched
	evidence["staged_event"] = staged.ID
	evidence["staged_delivered"] = delivered
	evidence["probe_errors"] = errText(ingestErr) + errText(stagedErr) + errText(triggersErr) + errText(pageErr)
	switch {
	case probeCancel != nil:
		r.fail(name, "cancelling the probe subscription failed: "+probeCancel.Error(), evidence)
	case ingestErr != nil || stagedErr != nil || triggersErr != nil || pageErr != nil:
		r.fail(name, "the cancellation probes could not be read: "+evidence["probe_errors"].(string), evidence)
	case stagingSubErr != nil || stagingCancel != nil:
		r.fail(name, "the staging cancellation probe failed: "+errText(stagingSubErr)+errText(stagingCancel), evidence)
	case launched || probeLaunched:
		r.fail(name, "a cancelled new-session subscription still dispatched a trigger", evidence)
	case delivered:
		r.fail(name, "a cancelled in-session subscription still delivered an event", evidence)
	default:
		r.pass(name,
			"cancellation is refused for unknown ids, foreign owners and non-creator sessions, succeeds for both modes for the owner, and a cancelled subscription neither launches nor delivers", evidence)
	}
}

// checkUnifiedEndedCaller proves that an ended session keeps history readable
// but can neither create nor cancel a subscription. Both live rules belong to
// named Inboxes: the ended caller receives on one created by a session of its own
// owner, and the control subscription belongs to a session of another owner.
func (r *runner) checkUnifiedEndedCaller(e *env, ctx *unifiedContext) {
	const name = "subscription.ended_caller_cannot_manage"
	const endedID = "smoke-uni-sess-ended"
	if _, err := e.registerOwnedSession(endedID, "Unified session to end", ctx.otherAgent, "omp", e.workspace, false); err != nil {
		r.fail(name, "register the session to end: "+err.Error(), nil)
		return
	}
	endedInbox, inboxErr := r.createNamedInbox(e, ctx.sessOther, "Unified ended caller Inbox")
	if inboxErr != nil {
		r.fail(name, "create the ended caller's named Inbox: "+inboxErr.Error(), nil)
		return
	}
	created, err := e.subscribeNamedInbox(endedID, endedInbox, false)
	if err != nil {
		r.fail(name, "subscribe before the end: "+err.Error(), map[string]any{"inbox": endedInbox.evidence()})
		return
	}
	// A control subscription owned by an active session proves that the id used
	// against the ended caller was valid and cancellable.
	controlInbox, controlInboxErr := r.createNamedInbox(e, ctx.sessTwo, "Unified control Inbox")
	if controlInboxErr != nil {
		r.fail(name, "create the control named Inbox: "+controlInboxErr.Error(), nil)
		return
	}
	control, controlErr := e.subscribeNamedInbox(ctx.sessTwo, controlInbox, false)
	if controlErr != nil {
		r.fail(name, "create the control subscription: "+controlErr.Error(), map[string]any{"inbox": controlInbox.evidence()})
		return
	}
	if err := e.endSession(endedID); err != nil {
		r.fail(name, "end the session: "+err.Error(), nil)
		return
	}
	status := e.sessionStatus(endedID)
	// Both refusals present the ended caller's own Inbox token, so the only thing
	// left to refuse them is the ended session itself.
	createStatus, createBody, createErr := e.toolAuthorized(endedID, "amg_subscribe",
		map[string]any{subscribeAppArg: "inbox", subscribeChannelArg: endedInbox.Channel}, endedInbox.Token)
	cancelStatus, cancelBody, cancelErr := e.toolAuthorized(endedID, "amg_unsubscribe",
		map[string]any{subscribeIDArg: control.ID}, endedInbox.Token)
	_, readErr := e.tool(endedID, "amg_apps", nil)
	_, survivorFound, survivorErr := e.subscriptionByID(created.ID)
	controlErr = e.unsubscribe(ctx.sessTwo, control.ID)
	evidence := map[string]any{
		"status":               status,
		"ended_inbox":          endedInbox.evidence(),
		"control_inbox":        controlInbox.evidence(),
		"create_status":        createStatus,
		"create_error":         errorText(createBody),
		"cancel_status":        cancelStatus,
		"cancel_error":         errorText(cancelBody),
		"target_subscription":  control,
		"history_read_error":   errText(readErr),
		"subscription_gone":    !survivorFound,
		"read_error":           errText(survivorErr),
		"control_cancel_error": errText(controlErr),
		"probe_errors":         errText(createErr) + errText(cancelErr),
	}
	switch {
	case status != "ended":
		r.fail(name, fmt.Sprintf("the session did not reach the ended state: %q", status), evidence)
	case evidence["probe_errors"].(string) != "":
		r.fail(name, "an ended-caller probe failed at the transport: "+evidence["probe_errors"].(string), evidence)
	case createStatus < 400:
		r.fail(name, fmt.Sprintf("an ended caller created a subscription (HTTP %d)", createStatus), evidence)
	case cancelStatus < 400:
		r.fail(name, fmt.Sprintf("an ended caller cancelled an existing subscription (HTTP %d)", cancelStatus), evidence)
	case readErr != nil:
		r.fail(name, "an ended caller could not read its history: "+readErr.Error(), evidence)
	case survivorErr != nil:
		r.fail(name, "re-read the ended caller's subscription: "+survivorErr.Error(), evidence)
	case survivorFound:
		r.fail(name, "the ended session's in-session subscription survived the explicit end", evidence)
	case controlErr != nil:
		r.fail(name, "the control subscription of an active session could not be cancelled: "+controlErr.Error(), evidence)
	default:
		r.pass(name,
			"an ended caller still reads history but can neither create nor cancel, its in-session subscription is gone, and an active session can still cancel the control subscription", evidence)
	}
}

// checkUnifiedWireShape proves the published record shape: the subscriber rules
// route carries only unified subscriptions, no record exposes the removed
// legacy keys, and the management list is an array filterable by owner.
func (r *runner) checkUnifiedWireShape(e *env, ctx *unifiedContext) {
	const name = "subscription.unified_wire_shape"
	// A fresh filtered subscription makes this shape assertion independent of
	// the order and cancellation of the other probes.
	probe, probeErr := e.subscribe(ctx.sessTwo, inSessionArgs("linear", false, []any{eqCondition("data.action", "remove")}))
	if probeErr != nil {
		r.fail(name, "create the shape probe subscription: "+probeErr.Error(), nil)
		return
	}
	defer func() { _ = e.unsubscribe(ctx.sessTwo, probe.ID) }()
	// A fresh new-session subscription proves the published snapshot carries the
	// Runtime target, independent of the other probes.
	runtimeProbe, runtimeProbeErr := e.subscribe(ctx.sessTwo,
		newSessionArgs("linear", []any{eqCondition("data.action", "remove")}, e.runtime.id, e.runtime.harness,
			e.workspace, "wire shape runtime snapshot", false))
	if runtimeProbeErr == nil {
		defer func() { _ = e.unsubscribe(ctx.sessTwo, runtimeProbe.ID) }()
	}
	status, body, err := e.getJSON("/api/v1/subscribers/"+ctx.sessTwo+"/rules", nil)
	if err != nil {
		r.fail(name, "read the subscriber rules route: "+err.Error(), nil)
		return
	}
	if status >= 300 {
		r.fail(name, fmt.Sprintf("the subscriber rules route answered HTTP %d: %s", status, errorText(body)), nil)
		return
	}
	var wrapper map[string]any
	if err := json.Unmarshal(body, &wrapper); err != nil {
		r.fail(name, "decode the subscriber rules route: "+err.Error(), map[string]any{"body": string(body)})
		return
	}
	keys := make([]string, 0, len(wrapper))
	for key := range wrapper {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	records := []map[string]any{}
	if raw, ok := wrapper["subscriptions"].([]any); ok {
		for _, item := range raw {
			if record, ok := item.(map[string]any); ok {
				records = append(records, record)
			}
		}
	}
	legacyKeys := []string{}
	missingKeys := []string{}
	withFilters := 0
	for _, record := range records {
		for _, key := range legacySubscriptionKeys {
			if _, ok := record[key]; ok {
				legacyKeys = append(legacyKeys, key)
			}
		}
		for _, key := range []string{"id", "mode", "owner_id", "app", "enabled"} {
			if _, ok := record[key]; !ok {
				missingKeys = append(missingKeys, key)
			}
		}
		if _, ok := record["filters"]; ok {
			withFilters++
		}
	}
	adminStatus, adminBody, adminErr := e.getJSON("/api/v1/subscriptions", nil)
	var adminList []map[string]any
	if adminErr == nil {
		if err := json.Unmarshal(adminBody, &adminList); err != nil {
			adminErr = fmt.Errorf("management route is not an array: %w (%s)", err, string(adminBody))
		}
	}
	sessionStatus, sessionBody, sessionErr := e.getJSON("/api/v1/subscriptions?owner_id="+ctx.sessTwo, nil)
	foreignStatus, foreignBody, foreignErr := e.getJSON("/api/v1/subscriptions?owner_id="+ctx.boundSession, nil)
	ownerScoped := true
	scopedHasProbe := false
	var sessionList []map[string]any
	if sessionErr == nil {
		if err := json.Unmarshal(sessionBody, &sessionList); err != nil {
			sessionErr = fmt.Errorf("owner-filtered route is not an array: %w (%s)", err, string(sessionBody))
		} else {
			for _, record := range sessionList {
				if record["owner_id"] != ctx.sessTwo {
					ownerScoped = false
				}
				if record["id"] == probe.ID {
					scopedHasProbe = true
				}
			}
		}
	}
	foreignHasProbe := false
	if foreignErr == nil {
		var foreignList []map[string]any
		if err := json.Unmarshal(foreignBody, &foreignList); err == nil {
			for _, record := range foreignList {
				if record["id"] == probe.ID {
					foreignHasProbe = true
				}
			}
		}
	}
	evidence := map[string]any{
		"probe":                      probe,
		"wrapper_keys":               keys,
		"records":                    len(records),
		"legacy_keys":                legacyKeys,
		"missing_keys":               missingKeys,
		"records_with_filters":       withFilters,
		"runtime_probe":              runtimeProbe,
		"runtime_probe_error":        errText(runtimeProbeErr),
		"management_status":          adminStatus,
		"management_records":         len(adminList),
		"owner_filtered_status":      sessionStatus,
		"owner_filtered":             len(sessionList),
		"owner_scoped":               ownerScoped,
		"owner_filtered_has_probe":   scopedHasProbe,
		"foreign_filtered_status":    foreignStatus,
		"foreign_filtered_has_probe": foreignHasProbe,
		"errors":                     errText(err) + errText(adminErr) + errText(sessionErr) + errText(foreignErr),
	}
	switch {
	case len(keys) != 1 || keys[0] != "subscriptions":
		r.fail(name, fmt.Sprintf("the subscriber rules route must carry only the unified subscriptions key, got %v", keys), evidence)
	case len(records) == 0:
		r.fail(name, "the subscriber rules route returned no unified record to inspect", evidence)
	case len(legacyKeys) > 0:
		r.fail(name, "a published record still exposes the removed keys: "+strings.Join(legacyKeys, ", "), evidence)
	case len(missingKeys) > 0:
		r.fail(name, "a published record is missing the required keys: "+strings.Join(missingKeys, ", "), evidence)
	case withFilters == 0:
		r.fail(name, "no published record exposes its filters", evidence)
	case runtimeProbeErr != nil:
		r.fail(name, "the runtime snapshot probe could not be created: "+runtimeProbeErr.Error(), evidence)
	case runtimeProbe.NewSessionSetup == nil || runtimeProbe.NewSessionSetup.Runtime != e.runtime.id ||
		runtimeProbe.NewSessionSetup.Harness != e.runtime.harness:
		r.fail(name, fmt.Sprintf("the published new-session snapshot is %+v, expected runtime %q with harness %q",
			runtimeProbe.NewSessionSetup, e.runtime.id, e.runtime.harness), evidence)
	case adminErr != nil:
		r.fail(name, "the management list could not be read: "+adminErr.Error(), evidence)
	case sessionErr != nil:
		r.fail(name, "the owner-filtered management list could not be read: "+sessionErr.Error(), evidence)
	case foreignErr != nil:
		r.fail(name, "the foreign-owner management list could not be read: "+foreignErr.Error(), evidence)
	case !ownerScoped || !scopedHasProbe:
		r.fail(name, "the owner_id filter neither scoped nor returned the probe subscription", evidence)
	case foreignHasProbe:
		r.fail(name, "another owner's filter returned this owner's subscription", evidence)
	default:
		r.pass(name,
			fmt.Sprintf("the rules route carries only subscriptions, %d unified records expose the required keys with no legacy names, and the management list scopes by owner_id", len(records)), evidence)
	}
}

// checkTriggerFailure covers the two failure boundaries of the settled design.
//
// A new-session subscription that names a Runtime which is not registered is
// refused at creation: no durable row is persisted and the error names the
// Runtime. A subscription that names a registered target which cannot create
// its session fails visibly on the matching event, keeps the triggering event
// readable and produces no gateway-local runner fallback.
func (r *runner) checkTriggerFailure(e *env, f *fixture) {
	if !r.group("trigger.failure") {
		return
	}
	// ---- creation-time rejection -------------------------------------------
	const creationName = "subscription.unregistered_runtime_rejected_at_creation"
	const owner = "smoke-agent-unavailable"
	const subscriptionID = "smoke-sub-unavailable"
	const absentRuntime = "smoke-rt-absent"
	settings, err := json.Marshal(map[string]any{
		"title":    "Smoke Agent (unregistered runtime)",
		"settings": map[string]any{"harness": "cursor", "workspace": e.workspace, "args": []string{}},
	})
	if err != nil {
		r.fail(creationName, "marshal agent settings: "+err.Error(), nil)
		return
	}
	if _, err := e.cli("agent", "set", owner, "--url", e.gw.url, "--json", string(settings)); err != nil {
		r.fail(creationName, "amg agent set failed: "+err.Error(), nil)
		return
	}
	body, err := json.Marshal(durableNewSessionBody(owner, "github",
		[]any{eqCondition("type", "issues.closed")}, true, false, absentRuntime, "cursor", e.workspace, "smoke: unregistered runtime"))
	if err != nil {
		r.fail(creationName, "marshal the durable subscription: "+err.Error(), nil)
		return
	}
	putErr := error(nil)
	if _, err := e.cli("subscription", "put", subscriptionID, "--url", e.gw.url, "--json", string(body)); err != nil {
		putErr = err
	}
	stored, found, readErr := e.subscriptionByID(subscriptionID)
	creationEvidence := map[string]any{
		"absent_runtime":     absentRuntime,
		"put_error":          errText(putErr),
		"subscription_id":    subscriptionID,
		"subscription":       stored,
		"subscription_found": found,
		"read_error":         errText(readErr),
		"registry":           runtimeIDsOf(e),
	}
	switch {
	case readErr != nil && stored.ID != "":
		r.fail(creationName, "the created row could not be read back: "+readErr.Error(), creationEvidence)
	case putErr == nil:
		r.fail(creationName,
			"a new-session subscription naming an unregistered Runtime was accepted; creation must reject an execution target that is not registered",
			creationEvidence)
	case !strings.Contains(putErr.Error(), absentRuntime):
		r.fail(creationName, "the refused creation does not name the Runtime: "+putErr.Error(), creationEvidence)
	case found:
		r.fail(creationName, "a refused creation still persisted a durable subscription", creationEvidence)
	default:
		r.pass(creationName,
			"a new-session subscription naming an unregistered Runtime is refused at creation, names it and persists no row: "+putErr.Error(),
			creationEvidence)
	}

	// ---- a registered target whose owning plugin is disabled ---------------
	//
	// The dispatch boundary is exercised deterministically: the durable row is
	// written while the selected registered Runtime is enabled, then its actual
	// owning plugin is disabled through the production lifecycle route, so the
	// matching event must fail visibly with no gateway-local fallback. The plugin
	// is re-enabled in deferred cleanup; native sessions the Runtime already owns
	// are unaffected by disabling the plugin.
	const dispatchName = "trigger.unavailable_runtime_explicit_failure"
	const dispatchOwner = "smoke-agent-unavailable-target"
	const dispatchSubscription = "smoke-sub-unavailable-target"
	list, _, listErr := e.runtimeDirectory()
	if listErr != nil {
		r.unconfirmed(dispatchName, "the runtime directory could not be read: "+listErr.Error())
		return
	}
	ownerPlugin := ""
	for _, record := range list {
		if record.ID == e.runtime.id {
			ownerPlugin = record.PluginID
			break
		}
	}
	if ownerPlugin == "" {
		r.unconfirmed(dispatchName,
			"the run's selected Runtime "+e.runtime.id+" is not published with an owning plugin, so no plugin could be disabled")
		return
	}
	dispatchSettings, err := json.Marshal(map[string]any{
		"title":    "Smoke Agent (disabled runtime plugin)",
		"settings": map[string]any{"harness": e.runtime.harness, "workspace": e.workspace, "args": []string{}},
	})
	if err != nil {
		r.fail(dispatchName, "marshal agent settings: "+err.Error(), nil)
		return
	}
	if _, err := e.cli("agent", "set", dispatchOwner, "--url", e.gw.url, "--json", string(dispatchSettings)); err != nil {
		r.fail(dispatchName, "amg agent set failed: "+err.Error(), nil)
		return
	}
	dispatchBody, err := json.Marshal(durableNewSessionBody(dispatchOwner, "github",
		[]any{eqCondition("type", "issues.closed")}, true, false, e.runtime.id, e.runtime.harness, e.workspace, "smoke: disabled runtime plugin"))
	if err != nil {
		r.fail(dispatchName, "marshal the durable subscription: "+err.Error(), nil)
		return
	}
	// The row is created while the Runtime is genuinely registered and enabled.
	if _, err := e.cli("subscription", "put", dispatchSubscription, "--url", e.gw.url, "--json", string(dispatchBody)); err != nil {
		r.fail(dispatchName, "a subscription naming the registered target "+e.runtime.id+" was refused at creation: "+err.Error(), nil)
		return
	}
	registeredBefore := containsString(runtimeIDsOf(e), e.runtime.id)
	disableErr := e.pluginEnabled(ownerPlugin, false)
	defer func() {
		if err := e.pluginEnabled(ownerPlugin, true); err != nil {
			r.logf("re-enabling the runtime plugin %s failed: %v", ownerPlugin, err)
			return
		}
		back := false
		pollUntil(time.Now().Add(30*time.Second), time.Second, func() (bool, string) {
			back = containsString(runtimeIDsOf(e), e.runtime.id)
			return back, "runtime directory"
		})
		r.logf("runtime plugin %s re-enabled; selected Runtime republished=%v", ownerPlugin, back)
	}()
	disabledIDs := runtimeIDsOf(e)
	event, _, _, err := e.postWebhook(githubIssuePayload("closed", 51, "arcadia/amg", "Disabled runtime plugin event"),
		githubHeaders("issues", "smoke-gh-unavailable"))
	if err != nil {
		r.fail(dispatchName, "ingest the matching event: "+err.Error(), nil)
		return
	}
	trigger, detail := r.awaitTerminalTrigger(e, dispatchOwner, event.ID, dispatchSubscription, 60*time.Second)
	ownerEvents, _ := e.uiEvents(dispatchOwner, "github", 50)
	preserved := hasEvent(ownerEvents, event.ID)
	evidence := map[string]any{
		"owning_plugin":          ownerPlugin,
		"target_id":              e.runtime.id,
		"registered_before":      registeredBefore,
		"disable_error":          errText(disableErr),
		"runtimes_after_disable": disabledIDs,
		"trigger":                trigger,
		"trigger_status":         trigger.Status,
		"trigger_error":          trigger.Error,
		"session_id":             trigger.SessionID,
		"session_registered":     e.sessionVisible(trigger.SessionID),
		"event_id":               event.ID,
		"event_preserved":        preserved,
		"probe":                  detail,
	}
	switch {
	case disableErr != nil:
		r.fail(dispatchName, "disabling the owning plugin "+ownerPlugin+" failed: "+disableErr.Error(), evidence)
	case !registeredBefore:
		r.fail(dispatchName, "the selected Runtime "+e.runtime.id+" was not registered before the fixture was built", evidence)
	case containsString(disabledIDs, e.runtime.id):
		r.fail(dispatchName, "the selected Runtime stayed published after its owning plugin was disabled", evidence)
	case trigger.ID == "":
		r.fail(dispatchName, "no trigger reached a terminal status: "+detail, evidence)
	case trigger.Runtime != "" && trigger.Runtime != e.runtime.id:
		r.fail(dispatchName, fmt.Sprintf("the dispatch reported Runtime %q instead of the named registered target %q, which would be a silent reroute", trigger.Runtime, e.runtime.id), evidence)
	case trigger.Runtime == "" && !strings.Contains(trigger.Error, e.runtime.id):
		r.fail(dispatchName, "the recorded failure neither names the targeted Runtime nor its runtime id: "+trigger.Error, evidence)
	case trigger.Status != "failed":
		r.fail(dispatchName, fmt.Sprintf("a matching event for a Runtime whose plugin is disabled must fail visibly, got status %q", trigger.Status), evidence)
	case strings.TrimSpace(trigger.Error) == "":
		r.fail(dispatchName, "the failed creation carries no visible reason", evidence)
	case trigger.SessionID != "" || evidence["session_registered"].(bool):
		r.fail(dispatchName, "a failed creation still produced a session", evidence)
	case !preserved:
		r.fail(dispatchName, "the triggering event was not preserved for the owner", evidence)
	default:
		r.pass(dispatchName,
			"with the owning plugin "+ownerPlugin+" disabled the named Runtime "+e.runtime.id+" failed visibly, registered no session and left the triggering event readable, with no gateway-local fallback",
			evidence)
	}
}

// runtimeIDsOf returns the runtime ids the live gateway publishes, for evidence.
func runtimeIDsOf(e *env) []string {
	list, _, err := e.runtimeDirectory()
	if err != nil {
		return nil
	}
	return runtimeIDs(list)
}
