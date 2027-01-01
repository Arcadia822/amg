package smokelib

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// checkDurableNewSessionLaunch proves that a durable new-session subscription
// from the management route starts a real OMP session, that the launch uses the
// creation-time setup snapshot instead of the owner's live Agent settings, that
// enable-notify=false keeps the trigger event silent, and that the same event
// never starts a second session.
func (r *runner) checkDurableNewSessionLaunch(e *env, f *fixture) {
	const launch = "trigger.runtime_real_session_launch"
	const promptCheck = "trigger.runtime_initial_prompt_evidence"
	const displayCheck = "trigger.runtime_entry_local_display"
	dependents := []string{
		promptCheck,
		displayCheck,
		"trigger.runtime_amg_open_receipt",
		"trigger.runtime_agent_reply",
		"trigger.runtime_no_repeat_same_event",
		"subscription.setup_snapshot_immutable",
		"subscription.new_session_notify_false_silent",
	}
	if !r.group("trigger.rules") {
		return
	}
	const owner = "smoke-omp-agent"
	const subscriptionID = "smoke-omp-durable-subscription"
	unavailableWorkspace := filepath.Join(e.root, "agent-workspace-unavailable")
	if e.runtime.id == "" {
		r.failPrereq(launch, "no session can be created because "+runtimePrereqReason,
			"ship a plugin whose manifest declares runtimes[] and let the subscription target it through new-session-setup.runtime; the smoke harness never starts a harness process itself",
			map[string]any{"runtime": e.runtime, "plugin_dir": e.runtime.pluginDir})
		r.unconfirmedAll(runtimePrereqReason, dependents...)
		return
	}
	// The release file this fixture's launched session waits for, in the very
	// workspace that session runs in, and the named Inbox its controlled
	// acknowledgement is addressed to. The runner creates that Inbox as session A
	// and reads it with its token; the launched session only publishes to the
	// address, which needs no credential.
	gate := notifyGatePath(e.ompWS)
	ackInbox, ackErr := r.createNamedInbox(e, f.sessA, "Smoke OMP acknowledgement inbox")
	if ackErr != nil {
		r.fail(launch, "create the acknowledgement Inbox: "+ackErr.Error(), nil)
		r.unconfirmedAll("no acknowledgement destination", dependents...)
		return
	}
	instruction := ompInstruction(ackInbox.Channel, gate)
	settings, marshalErr := json.Marshal(map[string]any{
		"title":    "Smoke OMP Agent",
		"settings": map[string]any{"harness": e.runtime.harness, "workspace": e.ompWS, "args": []string{}},
	})
	if marshalErr != nil {
		r.fail(launch, "marshal agent settings: "+marshalErr.Error(), nil)
		r.unconfirmedAll("no real session was launched", dependents...)
		return
	}
	if _, err := e.cli("agent", "set", owner, "--url", e.gw.url, "--json", string(settings)); err != nil {
		r.fail(launch, "amg agent set (Runtime harness) failed: "+err.Error(), nil)
		r.unconfirmedAll("the durable owner could not be registered", dependents...)
		return
	}
	body, marshalErr := json.Marshal(durableNewSessionBody(owner, "github",
		[]any{eqCondition("type", "issues.opened")}, true, false, e.runtime.id, e.runtime.harness, e.ompWS, instruction))
	if marshalErr != nil {
		r.fail(launch, "marshal the durable subscription: "+marshalErr.Error(), nil)
		r.unconfirmedAll("the durable subscription could not be marshalled", dependents...)
		return
	}
	if _, err := e.cli("subscription", "put", subscriptionID, "--url", e.gw.url, "--json", string(body)); err != nil {
		r.fail(launch, "amg subscription put (omp) failed: "+err.Error(), nil)
		r.unconfirmedAll("the durable subscription could not be persisted", dependents...)
		return
	}
	f.ompAgent, f.ompRule = owner, subscriptionID

	// The setup snapshot is recorded at creation. Replacing the owner's live
	// settings must neither rewrite the stored snapshot nor change the launch.
	snapshotBefore, found, snapshotReadErr := e.subscriptionByID(subscriptionID)
	liveSettings, _ := json.Marshal(map[string]any{
		"title":    "Smoke OMP Agent (rewritten after subscription creation)",
		"settings": map[string]any{"harness": "cursor", "workspace": unavailableWorkspace, "args": []string{}},
	})
	var liveErr error
	if _, err := e.cli("agent", "set", owner, "--url", e.gw.url, "--json", string(liveSettings)); err != nil {
		liveErr = err
	}
	snapshotAfter, _, _ := e.subscriptionByID(subscriptionID)
	snapshotKept := snapshotAfter.NewSessionSetup != nil &&
		setupEqual(snapshotBefore.NewSessionSetup, snapshotAfter.NewSessionSetup) &&
		snapshotAfter.NewSessionSetup.Runtime == e.runtime.id &&
		snapshotAfter.NewSessionSetup.Harness == e.runtime.harness &&
		snapshotAfter.NewSessionSetup.Workspace == e.ompWS &&
		snapshotAfter.NewSessionSetup.Instruction == instruction
	snapshotEvidence := map[string]any{
		"subscription_id":     subscriptionID,
		"found":               found,
		"read_error":          errText(snapshotReadErr),
		"snapshot_before":     snapshotBefore,
		"snapshot_after":      snapshotAfter,
		"live_settings_after": map[string]any{"harness": "cursor", "workspace": unavailableWorkspace},
		"live_settings_error": errText(liveErr),
		"snapshot_kept":       snapshotKept,
	}

	event, _, _, err := e.postWebhook(githubIssuePayload("opened", 61, "arcadia/amg", "Smoke: durable new-session trigger"),
		githubHeaders("issues", "smoke-gh-omp"))
	if err != nil {
		r.fail(launch, "ingest the matching event: "+err.Error(), nil)
		r.unconfirmedAll("no matching event was ingested", dependents...)
		return
	}
	f.ompEvent = event.ID
	trigger, launchDetail := r.awaitStartedTrigger(e, owner, event.ID, subscriptionID, e.cfg.ompTimeout)
	f.ompSession = trigger.SessionID
	evidenceLog := e.sessionEvidence(trigger.SessionID)
	sessionVisible := e.sessionVisible(trigger.SessionID)
	runtimeMatched := trigger.Runtime == e.runtime.id
	entryPresent := triggerReceiptPresent(trigger)
	launched := trigger.Status == "started" && trigger.SessionID != "" && sessionVisible
	// enable-notify=false controls the notification, not the launch: the trigger
	// event is one unread badge and no notification in the new session. Reading an
	// event clears its unread badge, and the fixture's own second step reads it, so
	// the badge is read here while that session still waits on its release file and
	// the release follows at once.
	unread, notified, stateDetail := -1, false, "no launch"
	if launched {
		unread, notified, stateDetail = r.launchedSessionState(e, trigger.SessionID, "github", event.ID, 1, false, 20*time.Second)
	}
	gateDetail := r.releaseNotifyGate(e, trigger, gate)
	proof, promptDetail := r.awaitNativeInitialInput(e, trigger, event.Summary, event.ID, instruction, e.cfg.ompTimeout)
	evidence := map[string]any{
		"trigger":                          trigger,
		"trigger_status":                   trigger.Status,
		"trigger_error":                    trigger.Error,
		"session_id":                       trigger.SessionID,
		"session_registered_in_gateway":    sessionVisible,
		"runtime":                          e.runtime.id,
		"trigger_runtime":                  trigger.Runtime,
		"runtime_request_id":               trigger.RuntimeRequestID,
		"runtime_session_ref":              trigger.RuntimeSessionRef,
		"entry_present":                    entryPresent,
		"event_id":                         event.ID,
		"instruction":                      instruction,
		"initial_prompt_missing":           proof.Missing,
		"initial_prompt_id_count":          proof.EventIDCount,
		"initial_prompt_instruction_count": proof.InstructionCount,
		"initial_prompt_entry_bytes":       len(proof.Entry),
		"initial_prompt_excerpt":           tail(proof.Entry, 2000),
		"initial_prompt_probe":             promptDetail,
		"native_capture_error":             proof.CaptureError,
		"native_read_command":              proof.ReadCommand,
		"native_get_command":               proof.GetCommand,
		"native_agent":                     proof.Agent,
		"native_shape":                     proof.Shape,
		"native_transport":                 proof.Transport,
		"native_transcript":                proof.Transcript,
		"native_ref_matches_entry":         refMatchesAgent(trigger, proof.Agent),
		"evidence_log_bytes":               len(evidenceLog),
		"evidence_log_tail":                tail(evidenceLog, 4000),
	}
	snapshotEvidence["launch_status"] = trigger.Status
	snapshotEvidence["launch_error"] = trigger.Error
	snapshotEvidence["launched"] = launched
	switch {
	case snapshotReadErr != nil || !found:
		r.fail("subscription.setup_snapshot_immutable",
			"the durable subscription could not be read back: "+errText(snapshotReadErr), snapshotEvidence)
	case liveErr != nil:
		r.fail("subscription.setup_snapshot_immutable",
			"rewriting the owner's live Agent settings failed: "+liveErr.Error(), snapshotEvidence)
	case !snapshotKept:
		r.fail("subscription.setup_snapshot_immutable",
			"rewriting the owner's live Agent settings changed the stored setup snapshot", snapshotEvidence)
	case !launched:
		r.fail("subscription.setup_snapshot_immutable",
			fmt.Sprintf("the live settings now name an unavailable harness and workspace, and the matching event started no session from the snapshot (status=%q error=%q): %s",
				trigger.Status, trigger.Error, launchDetail), snapshotEvidence)
	default:
		r.pass("subscription.setup_snapshot_immutable",
			"the durable subscription kept its creation-time setup snapshot: after the owner's live settings were replaced with an unavailable harness and workspace, the matching event still started a real session", snapshotEvidence)
	}
	switch {
	case !launched:
		r.failPrereq(launch,
			fmt.Sprintf("no real session was registered for the durable subscription (status=%q session=%q visible=%v error=%q): %s",
				trigger.Status, trigger.SessionID, sessionVisible, trigger.Error, launchDetail),
			"the selected Runtime must create its own session and register it with POST /api/v1/sessions carrying the trigger id", evidence)
	case !runtimeMatched:
		r.fail(launch, fmt.Sprintf("the trigger was delivered to runtime %q, expected %q", trigger.Runtime, e.runtime.id), evidence)
	case !entryPresent:
		r.fail(launch, "the created session carries no user-facing entry for the user", evidence)
	default:
		r.pass(launch,
			fmt.Sprintf("the durable new-session subscription had Runtime %s create session %s for event %s, registered against the trigger id with a user-facing entry",
				trigger.Runtime, trigger.SessionID, event.ID), evidence)
	}
	switch {
	case !launched:
		r.unconfirmed(promptCheck, "no real session was launched")
	case len(proof.Missing) > 0:
		r.fail(promptCheck,
			fmt.Sprintf("the initial input of session %s is not proven by its own native transcript, missing: %s", trigger.SessionID, strings.Join(proof.Missing, ", ")), evidence)
	case !refMatchesAgent(trigger, proof.Agent):
		r.fail(promptCheck,
			fmt.Sprintf("the Runtime reported session reference %q while its own entry targets agent %q", trigger.RuntimeSessionRef, proof.Agent), evidence)
	case proof.InstructionCount != 1:
		r.fail(promptCheck, fmt.Sprintf("the configured instruction appears %d times in the session's own initial user entry, expected exactly one initial injection", proof.InstructionCount), evidence)
	default:
		r.pass(promptCheck,
			"the created session's own native transcript shows its initial user entry carrying the event id, the summary and the configured instruction exactly once", evidence)
	}

	// The entry must be the one an operator can actually open on this machine.
	// A Tern session is shown by this machine's own Tern, including a session that
	// lives on another host, so the entry has to name that program and the very
	// session the Runtime's own reference reports. An entry of another shape is
	// not claimed here.
	entryBinary, entrySession, entryProblem := nativeEntryDisplay(trigger)
	entryRef, entryRefOK := parseNativeRuntimeRef(trigger.RuntimeSessionRef)
	displayEvidence := map[string]any{
		"entry":                string(trigger.Entry),
		"native_entry":         entryBinary,
		"native_entry_session": entrySession,
		"runtime_session_ref":  trigger.RuntimeSessionRef,
		"ref_session":          entryRef.Name,
		"problem":              entryProblem,
	}
	switch {
	case !entryPresent:
		r.unconfirmed(displayCheck, "the created session carries no user-facing entry")
	case entrySession == "" && entryProblem == "":
		r.unconfirmed(displayCheck, "the entry is not a display command this check can open on this machine")
	case entryProblem != "":
		r.fail(displayCheck, "the created session's entry cannot be opened on this machine: "+entryProblem, displayEvidence)
	case entryRefOK && entrySession != entryRef.Name:
		r.fail(displayCheck,
			fmt.Sprintf("the entry shows native session %q while the Runtime reference names %q", entrySession, entryRef.Name), displayEvidence)
	default:
		r.pass(displayCheck,
			fmt.Sprintf("the created session's entry is this machine's own %s switching to native session %q, the very session the Runtime reference reports, and the program exists and is executable here; the entry is a Tern control command, so it displays the session when run from a Tern pane (it reports its own error otherwise)",
				entryBinary, entrySession), displayEvidence)
	}

	notifyEvidence := map[string]any{
		"session_id":                       trigger.SessionID,
		"event_id":                         event.ID,
		"unread":                           unread,
		"notified":                         notified,
		"initial_prompt_instruction_count": proof.InstructionCount,
		"probe":                            stateDetail,
		"notify_gate":                      gate,
		"notify_gate_release":              gateDetail,
	}
	switch {
	case !launched:
		r.unconfirmed("subscription.new_session_notify_false_silent", "no real session was launched")
	case unread != 1:
		r.fail("subscription.new_session_notify_false_silent",
			fmt.Sprintf("the new session must carry the trigger event as exactly one unread badge, got %d: %s", unread, stateDetail), notifyEvidence)
	case notified:
		r.fail("subscription.new_session_notify_false_silent",
			"enable-notify=false still raised a notification for the trigger event", notifyEvidence)
	case proof.InstructionCount != 1:
		r.fail("subscription.new_session_notify_false_silent",
			fmt.Sprintf("the session's own initial user entry carries the configured instruction %d times, expected exactly one initial injection", proof.InstructionCount), notifyEvidence)
	default:
		r.pass("subscription.new_session_notify_false_silent",
			"enable-notify=false launched the session silently: the trigger event is exactly one unread badge with no notification and the initial input was injected once", notifyEvidence)
	}

	// The model's own amg_open receipt is the required proof of a real session.
	seen, receiptDetail := false, "no launch"
	if launched {
		seen, receiptDetail = r.awaitSeen(e, trigger.SessionID, event.ID, e.cfg.ompTimeout)
	}
	receiptEvidence := map[string]any{
		"session_id":        trigger.SessionID,
		"event_id":          event.ID,
		"seen":              seen,
		"probe":             receiptDetail,
		"evidence_log_tail": tail(e.sessionEvidence(f.ompSession), 4000),
		"gateway_log_tail":  tail(e.gw.logTail(40), 2000),
	}
	if !seen {
		r.fail("trigger.runtime_amg_open_receipt",
			"the launched session never marked the event seen through a real amg_open call: "+receiptDetail, receiptEvidence)
	} else {
		r.pass("trigger.runtime_amg_open_receipt",
			"the session created by the registered Runtime used amg_open on the event (state.seen=true)", receiptEvidence)
	}

	// The acknowledgement is model-dependent, so it is given a bounded window
	// before the controlled end. The required evidence stays the amg_open
	// receipt asserted above. The runner reads the named Inbox with its token:
	// the launched session published to the address, which needs no credential.
	replied, replyDetail := false, "no launch"
	if launched {
		replied, replyDetail = pollUntil(time.Now().Add(30*time.Second), 2*time.Second, func() (bool, string) {
			messages, err := e.retainNamedInbox(f.sessA, ackInbox, 100)
			if err != nil {
				return false, "read acknowledgement messages: " + err.Error()
			}
			for _, row := range messages.Events {
				if row.AppID == "inbox" && strings.Contains(row.Summary.Body, "amg-omp-ack") {
					return true, "acknowledged by " + row.ID
				}
			}
			return false, "no amg-omp-ack message in the acknowledgement Inbox yet"
		})
	}
	if replied {
		r.pass("trigger.runtime_agent_reply",
			"the Runtime-hosted session also sent its controlled amg_send acknowledgement",
			map[string]any{"inbox": ackInbox.evidence(), "probe": replyDetail})
	} else {
		r.unconfirmed("trigger.runtime_agent_reply",
			"observed no amg-omp-ack message in the bounded window; the required amg_open receipt is reported separately")
	}

	// The Runtime owns the session it created. Unless the operator asked for an
	// explicit end, this run leaves it running and records its native entry so
	// the session can be attached to and interacted with afterwards. An explicit
	// end ends both the gateway's session and, when the entry names one this
	// program can close, the Runtime's own native session - never another.
	hasReceipt := triggerReceiptPresent(trigger)
	if e.cfg.endRuntimeSessions {
		if trigger.SessionID != "" {
			if err := e.endSession(trigger.SessionID); err != nil {
				r.logf("ending the session %s failed: %v", trigger.SessionID, err)
			} else {
				status := ""
				pollUntil(time.Now().Add(20*time.Second), time.Second, func() (bool, string) {
					status = e.sessionStatus(trigger.SessionID)
					return status == "ended", "status=" + status
				})
				r.logf("session %s status after controlled end: %s", trigger.SessionID, status)
			}
		}
		if hasReceipt {
			e.endNativeRuntimeSession(r, trigger)
		}
	} else if launched || hasReceipt {
		e.retainRuntimeSession(trigger, event.ID, subscriptionID)
	}

	// A repeated delivery of the same event must not start a second session.
	before, _ := e.uiSubscribers()
	again, _, _, err := e.postWebhook(githubIssuePayload("opened", 61, "arcadia/amg", "Smoke: durable new-session trigger"),
		githubHeaders("issues", "smoke-gh-omp"))
	triggers, _ := e.uiTriggers(owner)
	after, _ := e.uiSubscribers()
	count := 0
	for _, trg := range triggers {
		if trg.EventID == event.ID && trg.SubscriptionID == subscriptionID {
			count++
		}
	}
	repeatEvidence := map[string]any{
		"subscription_id":    subscriptionID,
		"event_id":           event.ID,
		"redelivered_event":  errText(err),
		"trigger_count":      count,
		"subscribers_before": len(before),
		"subscribers_after":  len(after),
		"same_event":         again.ID == event.ID,
	}
	if count != 1 || len(after) != len(before) || again.ID != event.ID {
		r.fail("trigger.runtime_no_repeat_same_event",
			fmt.Sprintf("a repeated delivery must not start a second session (triggers=%d subscribers %d->%d)", count, len(before), len(after)), repeatEvidence)
	} else {
		r.pass("trigger.runtime_no_repeat_same_event",
			"the same event never starts a second session for the same subscription", repeatEvidence)
	}

	// Retire the durable row: every later event in this run must not be able to
	// start another session from it. The deletion itself is asserted by
	// cli.subscription_put_delete.
	if _, err := e.cli("subscription", "delete", subscriptionID, "--url", e.gw.url); err != nil {
		r.logf("deleting the durable subscription %s failed: %v", subscriptionID, err)
	}
}

// notifyGateWait bounds the fixture's own wait for its release file. The gate is a
// barrier, not a deadline: a launched session that is never released still
// proceeds after this bound and reports its own outcome, so a lost release fails
// the checks below with evidence instead of hanging the session.
const notifyGateWait = 60 * time.Second

// notifyGatePath is the release file one launched new-session fixture waits for
// before it reads the trigger event. It lives in that fixture's own workspace, so
// the file and the session that waits for it belong to the same run.
func notifyGatePath(workspace string) string {
	return filepath.Join(workspace, "amg-notify-gate")
}

// notifyGateWaitCommand is the bounded wait such a fixture runs first: it returns
// as soon as the runner released the gate, and gives up on its own bound.
func notifyGateWaitCommand(path string) string {
	steps := int(notifyGateWait / (200 * time.Millisecond))
	return fmt.Sprintf("i=0; while [ ! -e %s ] && [ \"$i\" -lt %d ]; do sleep 0.2; i=$((i+1)); done",
		nativeShellQuote(path), steps)
}

// toolNewSessionInstruction is the controlled instruction for the tool-created
// new-session launch. It is deliberately distinct from the durable scenario so
// the initial-prompt assertion proves which snapshot was used.
//
// Its first step is a bounded wait for the release file the runner owns: reading
// an event clears its unread badge and deletes its notification, so the runner
// must observe that state before the session's own model is allowed to read the
// event, and the wait is what keeps those two apart.
func toolNewSessionInstruction(targetAddress, gate string) string {
	return fmt.Sprintf("受控 tool 新会话验证：不要修改任何文件、不要写入用户工作区，只做下面三步。"+
		"第一步先在 Bash 里运行这条有界等待命令，等验证方创建释放文件 %s 之后再继续（最多等 %d 秒，文件出现即继续；如果这条命令无法运行就直接进入第二步）：%s；"+
		"第二步必须真实调用 amg_open 工具，event_id 使用上文给出的 Event ID，并确认返回的 state.seen 为 true；"+
		"第三步调用 amg_send 工具，format 为 amg.message.v1，content 为 amg-tool-ack，target 为 %s；随后直接结束本轮并停止。",
		gate, int(notifyGateWait.Seconds()), notifyGateWaitCommand(gate), targetAddress)
}

// checkToolNewSessionLifecycle proves that a new-session subscription created by
// a session tool belongs to the stable identity, survives its creator's end,
// still starts a fresh real session that reads the event through amg_open, that
// enable-notify=true raises that new session's notification for the trigger
// event exactly once, and that cancellation from the launched session neither
// stops the running session nor launches again.
func (r *runner) checkToolNewSessionLifecycle(e *env, f *fixture) {
	const survive = "subscription.tool_new_session_survives_creator_end"
	const notifiedCheck = "subscription.new_session_notify_true_notified"
	const cancelCheck = "subscription.cancel_does_not_stop_started_session"
	if !r.group("subscription.tool") {
		return
	}
	const owner = "smoke-tool-agent"
	const creator = "smoke-sess-tool-creator"
	if e.runtime.id == "" {
		r.failPrereq(survive, "no session can be created because "+runtimePrereqReason,
			"ship a plugin whose manifest declares runtimes[] and let the subscription target it through new-session-setup.runtime; the smoke harness never starts a harness process itself",
			map[string]any{"runtime": e.runtime, "plugin_dir": e.runtime.pluginDir})
		r.unconfirmedAll(runtimePrereqReason, notifiedCheck, cancelCheck)
		return
	}
	// The release file this fixture's launched session waits for, in the very
	// workspace that session runs in, and the named Inbox its controlled
	// acknowledgement is addressed to. The launched session publishes to the
	// address without a credential; the runner reads it with the Inbox token.
	gate := notifyGatePath(e.ompWS2)
	ackInbox, ackErr := r.createNamedInbox(e, f.sessA, "Smoke tool acknowledgement inbox")
	if ackErr != nil {
		r.fail(survive, "create the acknowledgement Inbox: "+ackErr.Error(), nil)
		r.unconfirmedAll("no acknowledgement destination", notifiedCheck, cancelCheck)
		return
	}
	instruction := toolNewSessionInstruction(ackInbox.Channel, gate)
	settings, marshalErr := json.Marshal(map[string]any{
		"title":    "Smoke tool-created new-session agent",
		"settings": map[string]any{"harness": e.runtime.harness, "workspace": e.ompWS2, "args": []string{}},
	})
	if marshalErr != nil {
		r.fail(survive, "marshal agent settings: "+marshalErr.Error(), nil)
		r.unconfirmedAll("the stable owner could not be registered", notifiedCheck, cancelCheck)
		return
	}
	if _, err := e.cli("agent", "set", owner, "--url", e.gw.url, "--json", string(settings)); err != nil {
		r.fail(survive, "amg agent set failed: "+err.Error(), nil)
		r.unconfirmedAll("the stable owner could not be registered", notifiedCheck, cancelCheck)
		return
	}
	if _, err := e.registerOwnedSession(creator, "Smoke tool-created session", owner, e.runtime.harness, e.ompWS2, false); err != nil {
		r.fail(survive, "register the creator session: "+err.Error(), nil)
		r.unconfirmedAll("the creator session could not be registered", notifiedCheck, cancelCheck)
		return
	}
	sub, err := e.subscribe(creator,
		newSessionArgs("github", []any{eqCondition("type", "issues.opened")}, e.runtime.id, e.runtime.harness, e.ompWS2, instruction, true))
	if err != nil {
		r.fail(survive, "amg_subscribe mode=new-session failed: "+err.Error(), nil)
		r.unconfirmedAll("the new-session subscription was not created", notifiedCheck, cancelCheck)
		return
	}
	recordEvidence := map[string]any{"subscription": sub}
	switch {
	case sub.Mode != modeNewSession || sub.OwnerID != owner || sub.CreatedBySessionID != creator:
		r.fail(survive, fmt.Sprintf("the tool-created record is mode=%q owner=%q created_by=%q", sub.Mode, sub.OwnerID, sub.CreatedBySessionID), recordEvidence)
		r.unconfirmedAll("the record did not match the request", notifiedCheck, cancelCheck)
		return
	case sub.App != "github" || !sub.EnableNotify || sub.Channel != "":
		r.fail(survive, fmt.Sprintf("the tool-created record has app=%q enable-notify=%v channel=%q", sub.App, sub.EnableNotify, sub.Channel), recordEvidence)
		r.unconfirmedAll("the record did not match the request", notifiedCheck, cancelCheck)
		return
	case !setupEqual(sub.NewSessionSetup, &wireSetup{Runtime: e.runtime.id, Harness: e.runtime.harness, Workspace: e.ompWS2, Instruction: instruction}):
		r.fail(survive, fmt.Sprintf("the recorded setup snapshot is %+v", sub.NewSessionSetup), recordEvidence)
		r.unconfirmedAll("the record did not keep the setup snapshot", notifiedCheck, cancelCheck)
		return
	}

	// The creator ends before the matching event arrives.
	if err := e.endSession(creator); err != nil {
		r.fail(survive, "end the creator session: "+err.Error(), recordEvidence)
		r.unconfirmedAll("the creator session could not be ended", notifiedCheck, cancelCheck)
		return
	}
	creatorStatus := e.sessionStatus(creator)
	survivor, survivorFound, surviveErr := e.subscriptionByID(sub.ID)
	recordEvidence["creator_status"] = creatorStatus
	recordEvidence["after_creator_end"] = survivor
	recordEvidence["read_error"] = errText(surviveErr)
	if creatorStatus != "ended" || surviveErr != nil || !survivorFound || survivor.ID != sub.ID {
		r.fail(survive, "the new-session subscription did not survive its creator's end", recordEvidence)
		r.unconfirmedAll("the subscription did not survive the creator end", notifiedCheck, cancelCheck)
		return
	}

	event, _, _, err := e.postWebhook(githubIssuePayload("opened", 62, "arcadia/amg", "Smoke: tool-created new-session"),
		githubHeaders("issues", "smoke-gh-tool-omp"))
	if err != nil {
		r.fail(survive, "ingest the matching event: "+err.Error(), recordEvidence)
		r.unconfirmedAll("no matching event was ingested", notifiedCheck, cancelCheck)
		return
	}
	trigger, launchDetail := r.awaitStartedTrigger(e, owner, event.ID, sub.ID, e.cfg.ompTimeout)
	evidenceLog := e.sessionEvidence(trigger.SessionID)
	sessionVisible := e.sessionVisible(trigger.SessionID)
	launched := trigger.Status == "started" && trigger.SessionID != "" && sessionVisible
	// enable-notify=true raises the new session's notification for the trigger
	// event, without a second harness injection.
	//
	// The launched session's own read is what destroys that evidence, so the state
	// is read first, while that session is still waiting on its release file, and
	// the release is written only afterwards. A release is attempted whenever the
	// session exists, so no path out of here leaves a fixture waiting on a gate
	// nobody watches.
	unread, notified, stateDetail := -1, false, "no launch"
	if launched {
		unread, notified, stateDetail = r.launchedSessionState(e, trigger.SessionID, "github", event.ID, 1, true, 20*time.Second)
	}
	gateDetail := r.releaseNotifyGate(e, trigger, gate)
	proof, promptDetail := r.awaitNativeInitialInput(e, trigger, event.Summary, event.ID, instruction, e.cfg.ompTimeout)
	notifyEvidence := map[string]any{
		"session_id":                       trigger.SessionID,
		"event_id":                         event.ID,
		"unread":                           unread,
		"notified":                         notified,
		"initial_prompt_instruction_count": proof.InstructionCount,
		"probe":                            stateDetail,
		"notify_gate":                      gate,
		"notify_gate_release":              gateDetail,
	}
	switch {
	case !launched:
		r.unconfirmed(notifiedCheck, "no real session was launched")
	case unread != 1:
		r.fail(notifiedCheck,
			fmt.Sprintf("the launched session must carry the trigger event as exactly one unread badge, got %d: %s", unread, stateDetail), notifyEvidence)
	case !notified:
		r.fail(notifiedCheck, "enable-notify=true did not raise a notification for the trigger event in the new session", notifyEvidence)
	case proof.InstructionCount != 1:
		r.fail(notifiedCheck, fmt.Sprintf("the session's own initial user entry carries the configured instruction %d times, expected exactly one initial injection", proof.InstructionCount), notifyEvidence)
	default:
		r.pass(notifiedCheck,
			"enable-notify=true raised the new session's notification for the trigger event, with the initial input injected exactly once", notifyEvidence)
	}
	seen, receiptDetail := false, "no launch"
	if launched {
		seen, receiptDetail = r.awaitSeen(e, trigger.SessionID, event.ID, e.cfg.ompTimeout)
	}
	evidence := map[string]any{
		"creator":                          creator,
		"creator_status":                   creatorStatus,
		"subscription":                     sub,
		"trigger":                          trigger,
		"trigger_status":                   trigger.Status,
		"trigger_error":                    trigger.Error,
		"session_id":                       trigger.SessionID,
		"session_registered_in_gateway":    sessionVisible,
		"event_id":                         event.ID,
		"instruction":                      instruction,
		"initial_prompt_missing":           proof.Missing,
		"initial_prompt_id_count":          proof.EventIDCount,
		"initial_prompt_instruction_count": proof.InstructionCount,
		"initial_prompt_entry_bytes":       len(proof.Entry),
		"initial_prompt_excerpt":           tail(proof.Entry, 2000),
		"initial_prompt_probe":             promptDetail,
		"native_capture_error":             proof.CaptureError,
		"native_read_command":              proof.ReadCommand,
		"native_get_command":               proof.GetCommand,
		"native_agent":                     proof.Agent,
		"native_shape":                     proof.Shape,
		"native_transport":                 proof.Transport,
		"native_transcript":                proof.Transcript,
		"native_ref_matches_entry":         refMatchesAgent(trigger, proof.Agent),
		"seen":                             seen,
		"receipt_probe":                    receiptDetail,
		"evidence_log_tail":                tail(evidenceLog, 4000),
		"probe":                            launchDetail,
	}
	switch {
	case !launched:
		r.failPrereq(survive,
			fmt.Sprintf("the tool-created subscription outlived its creator but started no real session (status=%q session=%q visible=%v error=%q): %s",
				trigger.Status, trigger.SessionID, sessionVisible, trigger.Error, launchDetail),
			"the selected Runtime must create its own session and register it with POST /api/v1/sessions carrying the trigger id", evidence)
	case len(proof.Missing) > 0:
		r.fail(survive, "the initial input is not proven by the session's own native transcript, missing: "+strings.Join(proof.Missing, ", "), evidence)
	case !refMatchesAgent(trigger, proof.Agent):
		r.fail(survive, fmt.Sprintf("the Runtime reported session reference %q while its own entry targets agent %q", trigger.RuntimeSessionRef, proof.Agent), evidence)
	case proof.InstructionCount != 1:
		r.fail(survive, fmt.Sprintf("the configured instruction appears %d times in the session's own initial user entry, expected exactly one initial injection", proof.InstructionCount), evidence)
	case !seen:
		r.fail(survive, "the launched session never marked the event seen through a real amg_open call: "+receiptDetail, evidence)
	default:
		r.pass(survive,
			fmt.Sprintf("a new-session subscription created by a session tool survived its creator's end and still started a fresh real session %s that read the event through amg_open", trigger.SessionID), evidence)
	}

	if !launched {
		r.unconfirmed(cancelCheck, "no real session was launched")
		return
	}
	// Optional side evidence: the launched session's own acknowledgement, read
	// from the named Inbox with the token only the runner holds.
	replied, replyDetail := pollUntil(time.Now().Add(20*time.Second), 2*time.Second, func() (bool, string) {
		messages, err := e.retainNamedInbox(f.sessA, ackInbox, 100)
		if err != nil {
			return false, "read acknowledgement messages: " + err.Error()
		}
		for _, row := range messages.Events {
			if row.AppID == "inbox" && strings.Contains(row.Summary.Body, "amg-tool-ack") {
				return true, "acknowledged by " + row.ID
			}
		}
		return false, "no amg-tool-ack message in the acknowledgement Inbox yet"
	})
	evidence["model_ack"] = map[string]any{"inbox": ackInbox.evidence(), "replied": replied, "probe": replyDetail}

	// Cancelling from the launched session of the same stable identity must stop
	// future launches and must not terminate the running session.
	cancelErr := e.unsubscribe(trigger.SessionID, sub.ID)
	statusAfterCancel := e.sessionStatus(trigger.SessionID)
	cancelledSub, cancelledFound, cancelledErr := e.subscriptionByID(sub.ID)
	again, _, _, againErr := e.postWebhook(githubIssuePayload("opened", 63, "arcadia/amg", "Smoke: tool-created new-session after cancel"),
		githubHeaders("issues", "smoke-gh-tool-omp-cancel"))
	time.Sleep(1500 * time.Millisecond)
	triggers, triggersErr := e.uiTriggers(owner)
	_, relaunched := triggerFor(triggers, again.ID, sub.ID)
	cancelEvidence := map[string]any{
		"cancel_error":         errText(cancelErr),
		"session_status":       statusAfterCancel,
		"session_still_active": statusAfterCancel == "active",
		"subscription_found":   cancelledFound,
		"subscription_after":   cancelledSub,
		"read_error":           errText(cancelledErr),
		"after_cancel_event":   again.ID,
		"after_cancel_error":   errText(againErr),
		"relaunched":           relaunched,
		"trigger_read_error":   errText(triggersErr),
	}
	evidence["cancellation"] = cancelEvidence
	switch {
	case cancelErr != nil:
		r.fail(cancelCheck, "the launched session of the same stable identity could not cancel the subscription: "+cancelErr.Error(), cancelEvidence)
	case cancelledErr != nil:
		r.fail(cancelCheck, "re-read the cancelled subscription: "+cancelledErr.Error(), cancelEvidence)
	case !cancelledFound || cancelledSub.Status != "cancelled" || cancelledSub.Enabled || cancelledSub.TerminatedAt == "":
		r.fail(cancelCheck, fmt.Sprintf("the cancelled subscription did not retain terminal cancelled state (found=%v status=%q enabled=%v terminated_at=%q)",
			cancelledFound, cancelledSub.Status, cancelledSub.Enabled, cancelledSub.TerminatedAt), cancelEvidence)
	case statusAfterCancel != "active":
		r.fail(cancelCheck, fmt.Sprintf("cancelling the subscription changed the running session status to %q", statusAfterCancel), cancelEvidence)
	case triggersErr != nil:
		r.fail(cancelCheck, "read the triggers after cancellation: "+triggersErr.Error(), cancelEvidence)
	case relaunched:
		r.fail(cancelCheck, "a cancelled new-session subscription started another session", cancelEvidence)
	default:
		r.pass(cancelCheck,
			"the launched session cancelled the subscription: the running session stayed active and a later matching event started no new session", cancelEvidence)
	}
	hasReceipt := triggerReceiptPresent(trigger)
	if e.cfg.endRuntimeSessions {
		if trigger.SessionID != "" {
			if err := e.endSession(trigger.SessionID); err != nil {
				r.logf("ending the tool-created session %s failed: %v", trigger.SessionID, err)
			}
		}
		if hasReceipt {
			e.endNativeRuntimeSession(r, trigger)
		}
	} else if launched || hasReceipt {
		e.retainRuntimeSession(trigger, event.ID, sub.ID)
	}
}

// retainRuntimeSession records a Runtime-created session this run leaves alive.
// The Runtime owns the session lifecycle, so the run reports the native entry it
// observed instead of claiming it terminated the native session.
func (e *env) retainRuntimeSession(trigger wireTrigger, eventID, subscriptionID string) {
	if trigger.SessionID == "" && strings.TrimSpace(trigger.RuntimeSessionRef) == "" {
		return
	}
	e.retainedRuntimeSessions = append(e.retainedRuntimeSessions, map[string]any{
		"gateway_session_id":  trigger.SessionID,
		"runtime":             trigger.Runtime,
		"runtime_request_id":  trigger.RuntimeRequestID,
		"runtime_session_ref": trigger.RuntimeSessionRef,
		"event_id":            eventID,
		"subscription_id":     subscriptionID,
		"entry":               string(trigger.Entry),
		"status":              trigger.Status,
	})
}

// endNativeRuntimeSession ends the native session this run itself created, on the
// host that owns it, after the gateway-side end. The session is attributed
// through this trigger's own Runtime reference: the reference's pane is resolved
// to the session that owns it, that session must be the one the reference names,
// and only it is ended, so a user's session can never be touched. The run never
// starts a native server; it only reuses the transport the reference already
// pointed at. A provider whose entry names no session this program can close
// keeps its own lifecycle, and that is recorded rather than papered over.
func (e *env) endNativeRuntimeSession(r *runner, trigger wireTrigger) {
	_, getCmd, agent, shape, transport, refErr := e.nativeSessionRefs(trigger)
	record := map[string]any{
		"gateway_session_id":  trigger.SessionID,
		"runtime":             trigger.Runtime,
		"runtime_session_ref": trigger.RuntimeSessionRef,
		"native_agent":        agent,
		"native_shape":        string(shape),
		"native_transport":    string(transport.Kind),
	}
	defer func() { e.nativeRuntimeEnds = append(e.nativeRuntimeEnds, record) }()
	if refErr != nil {
		record["outcome"] = "unavailable"
		record["detail"] = refErr.Error()
		return
	}
	if shape != nativeShapeTern {
		// Only a session this program can attribute from the Runtime's own
		// reference is ended here; anything else stays the provider's lifecycle.
		record["outcome"] = "left-to-provider"
		return
	}
	ref, ok := parseNativeRuntimeRef(trigger.RuntimeSessionRef)
	if !ok {
		record["outcome"] = "unavailable"
		record["detail"] = "the Runtime reference names no native session"
		return
	}
	record["native_target"] = ref.Target
	record["native_session"] = ref.Name
	out, err := runNativeCapture(getCmd, 20*time.Second)
	raw, ok := nativeJSONValue(out)
	if !ok {
		record["outcome"] = "failed"
		record["detail"] = fmt.Sprintf("read the native record of pane %s: %v", agent, errText(err))
		return
	}
	owner, err := ternSessionForBlock(raw, agent)
	if err != nil {
		record["outcome"] = "failed"
		record["detail"] = err.Error()
		return
	}
	if owner != ref.Name {
		record["outcome"] = "refused"
		record["detail"] = fmt.Sprintf("the native record puts pane %s in session %q while the Runtime reference names %q; no session was ended", agent, owner, ref.Name)
		return
	}
	kill, err := transport.Command("kill", "session", ref.Name, "--json")
	if err != nil {
		record["outcome"] = "failed"
		record["detail"] = fmt.Sprintf("build native kill command: %v", err)
		return
	}
	record["native_end_command"] = kill
	out, err = runNativeCapture(kill, 20*time.Second)
	if err != nil {
		record["outcome"] = "failed"
		record["detail"] = err.Error()
		record["output"] = tail(out, 2000)
		r.logf("ending native session %s failed: %v", ref.Name, err)
		return
	}
	record["outcome"] = "ended"
	record["output"] = tail(out, 2000)
	r.logf("ended the native session %s (%s) created for trigger %s", ref.Name, ref.Target, trigger.ID)
}

// ternSessionForBlock names the Tern session that owns one pane, from Tern's own
// inspect record, so a native end is scoped to that session and nothing else.
func ternSessionForBlock(raw []byte, pane string) (string, error) {
	var record struct {
		Sessions []struct {
			Name string `json:"name"`
			Tabs []struct {
				Blocks []struct {
					ID json.Number `json:"id"`
				} `json:"blocks"`
			} `json:"tabs"`
		} `json:"sessions"`
	}
	if err := json.Unmarshal(raw, &record); err != nil {
		return "", err
	}
	for _, session := range record.Sessions {
		for _, tab := range session.Tabs {
			for _, block := range tab.Blocks {
				if sameNativeHandle(block.ID.String(), pane) && strings.TrimSpace(session.Name) != "" {
					return strings.TrimSpace(session.Name), nil
				}
			}
		}
	}
	return "", fmt.Errorf("no native session owns pane %s", pane)
}

// checkConfigSubscriptions proves that the canonical configuration fixture
// loads through the unified subscriptions key with its agent owner and the
// recorded new-session setup snapshot.
func (r *runner) checkConfigSubscriptions(e *env, f *fixture) {
	if !r.group("config.subscriptions") {
		return
	}
	const name = "config.subscriptions_loaded"
	configPath := filepath.Join(e.repo, "examples", "amg.json")
	if _, err := os.Stat(configPath); err != nil {
		r.failPrereq(name, fmt.Sprintf("the canonical configuration fixture %s is missing: %v", configPath, err),
			"the repository must ship examples/amg.json with agents[] and subscriptions[]", nil)
		return
	}
	gw, err := startGateway(r, gwParams{
		bin:        e.bin,
		dir:        e.repo,
		dataDir:    filepath.Join(e.root, "config-data"),
		listen:     "127.0.0.1:0",
		retention:  30 * 24 * time.Hour,
		webDir:     e.webDir,
		configPath: configPath,
		env:        append([]string{}, os.Environ()...),
	})
	if err != nil {
		r.fail(name, "the gateway did not start with --config "+configPath+": "+err.Error(), nil)
		return
	}
	defer gw.stop()
	original := e.gw
	e.gw = gw
	defer func() { e.gw = original }()

	subs, readErr := e.allSubscriptions("")
	subscribers, subscriberErr := e.uiSubscribers()
	records := map[string]wireSubscription{}
	for _, sub := range subs {
		records[sub.ID] = sub
	}
	agentPresent := false
	for _, subscriber := range subscribers {
		if subscriber.ID == "amg-ci" && subscriber.Kind == "agent" {
			agentPresent = true
		}
	}
	declared, found := records["github-ci-failure"]
	evidence := map[string]any{
		"config":           "examples/amg.json",
		"subscriptions":    subscriptionIDs(subs),
		"declared":         declared,
		"agent_present":    agentPresent,
		"subscriber_count": len(subscribers),
		"read_errors":      errText(readErr) + errText(subscriberErr),
	}
	switch {
	case readErr != nil || subscriberErr != nil:
		r.fail(name, "reading the loaded configuration failed: "+evidence["read_errors"].(string), evidence)
	case !found:
		r.fail(name, "the configured subscriptions[] rows were not loaded", evidence)
	case declared.Mode != modeNewSession || declared.OwnerID != "amg-ci" || declared.App != "github":
		r.fail(name, fmt.Sprintf("the loaded row is mode=%q owner=%q app=%q", declared.Mode, declared.OwnerID, declared.App), evidence)
	case declared.Enabled:
		r.fail(name, "the configured enabled=false row was loaded as enabled", evidence)
	case declared.EnableNotify:
		r.fail(name, "the configured enable-notify=false row was loaded with notifications on", evidence)
	case declared.NewSessionSetup == nil || declared.NewSessionSetup.Runtime == "":
		r.failPrereq(name, fmt.Sprintf("the loaded row keeps no Runtime target: %+v", declared.NewSessionSetup),
			"the canonical configuration fixture examples/amg.json must declare new-session-setup.runtime next to harness/workspace/instruction", evidence)
	case declared.NewSessionSetup.Harness != "omp" ||
		declared.NewSessionSetup.Instruction == "" || declared.NewSessionSetup.Workspace == "":
		r.fail(name, fmt.Sprintf("the loaded row did not keep its new-session setup: %+v", declared.NewSessionSetup), evidence)
	case len(declared.Filters) != 2:
		r.fail(name, fmt.Sprintf("the loaded row kept %d of the 2 declared filters", len(declared.Filters)), evidence)
	case !agentPresent:
		r.fail(name, "the configured agents[] owner subscriber is missing", evidence)
	default:
		r.pass(name,
			"examples/amg.json loaded agents[] and subscriptions[] through the unified management route, keeping the new-session setup snapshot and the disabled state", evidence)
	}
}

// readEvidenceLog returns the complete evidence log AMG itself keeps for one
// session. It is deliberately not windowed: an initial-input record is written
// near the head of the file, so a tail-only read could report a missing segment
// that is actually present.
func readEvidenceLog(dataDir, sessionID string) string {
	if sessionID == "" {
		return ""
	}
	raw, err := os.ReadFile(filepath.Join(dataDir, "sessions", sessionID+".evidence.log"))
	if err != nil {
		return ""
	}
	return string(raw)
}

// sessionEvidence returns any evidence log the selected Runtime provider itself
// wrote for one session: AMG's own copy under <data-dir>/sessions and the
// provider's own directory when --runtime-evidence-dir names one. It is a
// supplemental surface only; the authoritative initial-input proof is the
// native transcript read through the entry the Runtime returned.
func (e *env) sessionEvidence(sessionID string) string {
	if sessionID == "" {
		return ""
	}
	parts := []string{}
	if raw := readEvidenceLog(e.dataDir, sessionID); raw != "" {
		parts = append(parts, raw)
	}
	if e.runtime.evidenceDir != "" {
		path := filepath.Join(e.runtime.evidenceDir, sessionID+".evidence.log")
		if raw, err := os.ReadFile(path); err == nil {
			parts = append(parts, string(raw))
		}
	}
	return strings.Join(parts, "\n")
}
