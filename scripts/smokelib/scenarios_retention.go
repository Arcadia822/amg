package smokelib

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
	"github.com/santhosh-tekuri/jsonschema/v6"
	_ "modernc.org/sqlite"
)

// ---------------------------------------------------------------------------
// retention on a dedicated short-retention gateway
// ---------------------------------------------------------------------------

func (r *runner) checkRetention(e *env) {
	if !r.group("retention.window") {
		return
	}
	const retention = 8 * time.Second
	dataDir := filepath.Join(e.root, "retention-data")
	gw, err := startGateway(r, gwParams{
		bin:       e.bin,
		dir:       e.repo,
		dataDir:   dataDir,
		listen:    "127.0.0.1:0",
		retention: retention,
		webDir:    e.webDir,
		env:       append([]string{}, os.Environ()...),
	})
	if err != nil {
		r.fail("retention.exclusive_window", "short-retention gateway did not start: "+err.Error(), nil)
		r.unconfirmed("retention.read_does_not_extend", "short-retention gateway did not start")
		r.unconfirmed("retention.redelivery_does_not_retime", "short-retention gateway did not start")
		return
	}
	defer gw.stop()

	original := e.gw
	e.gw = gw
	defer func() { e.gw = original }()

	session, err := e.registerSession("smoke-sess-retention", "Smoke retention session")
	if err != nil {
		r.fail("retention.exclusive_window", "register retention session: "+err.Error(), nil)
		r.unconfirmed("retention.read_does_not_extend", "no retention session")
		r.unconfirmed("retention.redelivery_does_not_retime", "no retention session")
		return
	}
	if _, err := e.subscribe(session.ID, inSessionArgs("github", false, []any{eqCondition("data.action", "opened")})); err != nil {
		r.fail("retention.exclusive_window", "subscribe retention session: "+err.Error(), nil)
		r.unconfirmed("retention.read_does_not_extend", "no retention subscription")
		r.unconfirmed("retention.redelivery_does_not_retime", "no retention subscription")
		return
	}
	event, _, _, err := e.postWebhook(githubPullRequestPayload("opened", 71, "arcadia/amg", "Retention event"),
		githubHeaders("pull_request", "smoke-gh-retention"))
	if err != nil {
		r.fail("retention.exclusive_window", "ingest retention event: "+err.Error(), nil)
		r.unconfirmed("retention.read_does_not_extend", "no retention event")
		r.unconfirmed("retention.redelivery_does_not_retime", "no retention event")
		return
	}
	started := time.Now()
	badges, _ := e.uiBadges(session.ID)
	unreadInitial, _ := badgeFor(badges, "github")
	page, _ := e.uiEvents(session.ID, "github", 20)
	presentInitially := hasEvent(page, event.ID)

	// A read inside the window must not extend it.
	time.Sleep(time.Until(started.Add(1500 * time.Millisecond)))
	readDetail, readErr := e.uiDetail(session.ID, event.ID)

	// Re-delivering the same event must not restart its receive clock.
	time.Sleep(time.Until(started.Add(4 * time.Second)))
	redelivered, _, _, redeliverErr := e.postWebhook(githubPullRequestPayload("opened", 71, "arcadia/amg", "Retention event"),
		githubHeaders("pull_request", "smoke-gh-retention"))
	evidence := map[string]any{
		"retention":         retention.String(),
		"event_id":          event.ID,
		"present_initially": presentInitially,
		"unread_initially":  unreadInitial,
		"read_error":        errText(readErr),
		"redelivery_error":  errText(redeliverErr),
		"redelivered_event": redelivered.ID,
		"received_at_equal": redelivered.ReceivedAt.Equal(event.ReceivedAt),
	}
	if redeliverErr != nil || redelivered.ID != event.ID || !redelivered.ReceivedAt.Equal(event.ReceivedAt) {
		r.fail("retention.redelivery_does_not_retime",
			"re-delivery inside the window must return the original event with the original receive time", evidence)
	} else {
		r.pass("retention.redelivery_does_not_retime",
			"a repeated delivery kept the original event id and receive timestamp", evidence)
	}

	// Wait past the window; reads and re-delivery must not have extended it.
	time.Sleep(time.Until(started.Add(retention + 4*time.Second)))
	page, _ = e.uiEvents(session.ID, "github", 20)
	stillPresent := hasEvent(page, event.ID)
	badges, _ = e.uiBadges(session.ID)
	unreadFinal, _ := badgeFor(badges, "github")
	status, body, detailErr := e.getJSON("/api/v1/subscribers/"+session.ID+"/events/"+event.ID, nil)
	evidence["after_window"] = map[string]any{
		"event_present":      stillPresent,
		"unread":             unreadFinal,
		"detail_status":      status,
		"detail_error":       errText(detailErr),
		"detail_body":        tail(string(body), 400),
		"read_inside_window": !readErr2(readErr),
	}
	if stillPresent || unreadFinal != 0 || status < 300 {
		r.fail("retention.exclusive_window",
			fmt.Sprintf("the event is still readable after the retention window (present=%v unread=%d detail_status=%d)", stillPresent, unreadFinal, status), evidence)
	} else {
		r.pass("retention.exclusive_window",
			fmt.Sprintf("finite retention expired the event and its badge after %s", retention), evidence)
	}
	if readErr2(readErr) {
		r.fail("retention.read_does_not_extend", "reading the event inside the window failed: "+readErr.Error(), evidence)
	} else if readDetail.State.Seen {
		r.fail("retention.read_does_not_extend", "the read-only read inside the window marked the event seen", evidence)
	} else {
		r.pass("retention.read_does_not_extend",
			"reading (and re-delivering) inside the window did not extend retention or change seen state", evidence)
	}
}

// checkHistoricalArchive proves the FAC-23 fact move end to end on its own
// isolated gateway pair: the first run ingests one real Inbox message (so the
// stored row indexes a real stream message, exactly like a pre-cutover
// database), its row is then relabelled to the removed agent_message identity
// while the gateway is stopped, and the second run's startup migration has to
// move that fact into the read-only "historical" archive. The archive is then
// read by its ORIGINAL event id over HTTP (scope=retained and the detail route)
// and over the CLI, and a third run must move nothing again.
func (r *runner) checkHistoricalArchive(e *env) {
	if !r.group("historical.archive") {
		return
	}
	const httpCheck = "historical.archive_retained_reads"
	const envelopeCheck = "historical.archive_original_envelope"
	const cliCheck = "historical.archive_cli_retained"
	const restartCheck = "historical.archive_badge_and_restart"
	const session = "smoke-sess-archive"

	dataDir := filepath.Join(e.root, "archive-data")
	start := func() (*gateway, error) {
		return startGateway(r, gwParams{
			bin:       e.bin,
			dir:       e.repo,
			dataDir:   dataDir,
			listen:    "127.0.0.1:0",
			retention: 30 * 24 * time.Hour,
			webDir:    e.webDir,
			env:       append([]string{}, os.Environ()...),
		})
	}
	stop := func(gw *gateway) {
		if gw != nil {
			gw.stop()
		}
	}

	gw, err := start()
	if err != nil {
		r.fail(httpCheck, "the archive gateway did not start: "+err.Error(), nil)
		r.unconfirmed(envelopeCheck, "no archive gateway")
		r.unconfirmed(cliCheck, "no archive gateway")
		r.unconfirmed(restartCheck, "no archive gateway")
		return
	}
	original := e.gw
	e.gw = gw
	defer func() {
		stop(gw)
		e.gw = original
	}()

	if _, err := e.registerOwnedSession(session, "Smoke archive session", "", "", "", false); err != nil {
		r.fail(httpCheck, "register the archive session: "+err.Error(), nil)
		r.unconfirmed(envelopeCheck, "no archive session")
		r.unconfirmed(cliCheck, "no archive session")
		r.unconfirmed(restartCheck, "no archive session")
		return
	}
	// The event is a real Inbox admission: its row indexes the stream message the
	// gateway published, which is what the migration republishes. A named Inbox is
	// the only live destination, so the archive session creates one and subscribes
	// to it with its token; the unread fact the restart check follows comes from
	// that delivery.
	archiveInbox, inboxErr := r.createNamedInbox(e, session, "Smoke archive Inbox")
	if inboxErr != nil {
		r.fail(httpCheck, "create the archive Inbox: "+inboxErr.Error(), nil)
		r.unconfirmed(envelopeCheck, "no archive Inbox")
		r.unconfirmed(cliCheck, "no archive Inbox")
		r.unconfirmed(restartCheck, "no archive Inbox")
		return
	}
	if _, err := e.subscribeNamedInbox(session, archiveInbox, false); err != nil {
		r.fail(httpCheck, "subscribe the archive session to its Inbox: "+err.Error(), map[string]any{"inbox": archiveInbox.evidence()})
		r.unconfirmed(envelopeCheck, "no archive subscription")
		r.unconfirmed(cliCheck, "no archive subscription")
		r.unconfirmed(restartCheck, "no archive subscription")
		return
	}
	sendRaw, err := e.tool(session, "amg_send", map[string]any{
		"format":  "amg.message.v1",
		"target":  archiveInbox.Channel,
		"title":   "Legacy archive proof",
		"content": "legacy-archive-payload",
		"data":    map[string]any{"order_id": int64(9007199254740993)},
	})
	if err != nil {
		r.fail(httpCheck, "ingest the event to archive: "+err.Error(), nil)
		r.unconfirmed(envelopeCheck, "no event to archive")
		r.unconfirmed(cliCheck, "no event to archive")
		r.unconfirmed(restartCheck, "no event to archive")
		return
	}
	var sent wireEvent
	if err := json.Unmarshal(sendRaw, &sent); err != nil {
		r.fail(httpCheck, "decode the ingested event: "+err.Error(), nil)
		r.unconfirmed(envelopeCheck, "no event to archive")
		r.unconfirmed(cliCheck, "no event to archive")
		r.unconfirmed(restartCheck, "no event to archive")
		return
	}
	stop(gw)

	// Relabel the stored row to the pre-cutover identity: the same row shape an
	// old database holds, with its original stream message still in place.
	relabelled := -1
	db, dbErr := sql.Open("sqlite", "file:"+filepath.Join(dataDir, "amg.db")+"?_pragma=busy_timeout(5000)")
	if dbErr == nil {
		res, execErr := db.Exec(`UPDATE events SET app_id = 'agent_message', type = 'direct', channel = 'direct' WHERE id = ?`, sent.ID)
		if execErr != nil {
			dbErr = execErr
		} else if n, rowsErr := res.RowsAffected(); rowsErr != nil {
			dbErr = rowsErr
		} else {
			relabelled = int(n)
		}
		_ = db.Close()
	}
	if dbErr != nil || relabelled != 1 {
		detail := fmt.Sprintf("relabel %d stored rows: err=%v", relabelled, dbErr)
		r.fail(httpCheck, "the pre-cutover row could not be prepared: "+detail, nil)
		r.unconfirmed(envelopeCheck, detail)
		r.unconfirmed(cliCheck, detail)
		r.unconfirmed(restartCheck, detail)
		return
	}

	// The second run migrates on startup.
	gw, err = start()
	if err != nil {
		detail := "the cutover gateway did not start: " + err.Error()
		r.fail(httpCheck, detail, nil)
		r.unconfirmed(envelopeCheck, detail)
		r.unconfirmed(cliCheck, detail)
		r.unconfirmed(restartCheck, detail)
		return
	}
	e.gw = gw
	migrationLine := ""
	for _, line := range strings.Split(gw.logAll(), "\n") {
		if strings.Contains(line, "FAC-23 migration:") {
			migrationLine = strings.TrimSpace(line)
		}
	}

	status, body, readErr := e.getJSON("/api/v1/subscribers/"+session+"/apps/historical/events?scope=retained&limit=10", nil)
	retained := wireEventPage{}
	decodeErr := error(nil)
	if readErr == nil && status < 300 {
		decodeErr = json.Unmarshal(body, &retained)
	}
	evidence := map[string]any{
		"event_id":       sent.ID,
		"relabelled":     relabelled,
		"migration_line": migrationLine,
		"http_status":    status,
		"retained_ids":   pageIDs(retained),
		"read_error":     errText(readErr) + errText(decodeErr),
	}
	if readErr != nil || status >= 300 || decodeErr != nil {
		r.fail(httpCheck, fmt.Sprintf("the HTTP retained read failed (status %d): %s", status, evidence["read_error"]), evidence)
		r.unconfirmed(envelopeCheck, "the archived event was not listed")
		r.unconfirmed(cliCheck, "the archived event was not listed")
		r.unconfirmed(restartCheck, "the archived event was not listed")
		return
	}
	if migrationLine == "" {
		r.fail(httpCheck, "the startup migration reported nothing; expected one archived event", evidence)
		r.unconfirmed(envelopeCheck, "no migration receipt")
		r.unconfirmed(cliCheck, "no migration receipt")
		r.unconfirmed(restartCheck, "no migration receipt")
		return
	}
	if !hasEvent(retained, sent.ID) {
		r.fail(httpCheck, fmt.Sprintf("the original event id %s is missing from the retained archive: %v", sent.ID, pageIDs(retained)), evidence)
		r.unconfirmed(envelopeCheck, "the archived event was not listed")
		r.unconfirmed(cliCheck, "the archived event was not listed")
		r.unconfirmed(restartCheck, "the archived event was not listed")
		return
	}
	r.pass(httpCheck, fmt.Sprintf("the startup migration archived the fact and the original id %s is readable through the HTTP retained read", sent.ID), evidence)

	// The detail route by the original event id discloses the archive envelope.
	detail, detailErr := e.uiDetail(session, sent.ID)
	evidence = map[string]any{"event_id": sent.ID, "detail_error": errText(detailErr)}
	if detailErr != nil {
		r.fail(envelopeCheck, "reading the archived event by its original id failed: "+detailErr.Error(), evidence)
	} else {
		var envelope struct {
			Format   string `json:"format"`
			Original struct {
				AppID   string `json:"app_id"`
				Type    string `json:"type"`
				Channel string `json:"channel"`
			} `json:"original"`
			Payload json.RawMessage `json:"payload"`
		}
		decoder := json.NewDecoder(bytes.NewReader(detail.Event.Data))
		decoder.UseNumber()
		var payloadErr error
		if err := json.Unmarshal(detail.Event.Data, &envelope); err != nil {
			payloadErr = err
		}
		var payload map[string]any
		if err := decoder.Decode(&payload); err != nil && payloadErr == nil {
			payloadErr = err
		}
		evidence["app_id"] = detail.Event.AppID
		evidence["format"] = envelope.Format
		evidence["original"] = envelope.Original
		evidence["payload_error"] = errText(payloadErr)
		content := ""
		order := ""
		if message, ok := payload["payload"].(map[string]any); ok {
			if body, ok := message["message"].(map[string]any); ok {
				content, _ = body["content"].(string)
				if data, ok := body["data"].(map[string]any); ok {
					if number, ok := data["order_id"].(json.Number); ok {
						order = number.String()
					}
				}
			}
		}
		evidence["payload_content"] = content
		evidence["payload_order_id"] = order
		switch {
		case payloadErr != nil:
			r.fail(envelopeCheck, "the archived envelope could not be decoded: "+payloadErr.Error(), evidence)
		case detail.Event.AppID != "historical":
			r.fail(envelopeCheck, fmt.Sprintf("the archived event reports app_id=%q, expected historical", detail.Event.AppID), evidence)
		case envelope.Format != "amg.historical.v1":
			r.fail(envelopeCheck, fmt.Sprintf("the archived envelope format is %q", envelope.Format), evidence)
		case envelope.Original.AppID != "agent_message" || envelope.Original.Type != "direct" || envelope.Original.Channel != "direct":
			r.fail(envelopeCheck, fmt.Sprintf("the archived envelope lost the original identity: %+v", envelope.Original), evidence)
		case content != "legacy-archive-payload" || order != "9007199254740993":
			r.fail(envelopeCheck, fmt.Sprintf("the original payload was not preserved verbatim: content=%q order=%q", content, order), evidence)
		default:
			r.pass(envelopeCheck, "the original event id now reads as the historical archive with its original identity and payload bytes preserved", evidence)
		}
	}

	// The CLI reaches the same archive with the original event id.
	cliOut, cliErr := e.cli("tool", "amg_app", "--session", session, "--json",
		`{"app_id":"historical","scope":"retained","limit":10}`, "--url", e.gw.url)
	cliPage := wireEventPage{}
	cliDecodeErr := error(nil)
	if cliErr == nil {
		cliDecodeErr = json.Unmarshal(cliOut, &cliPage)
	}
	evidence = map[string]any{
		"event_id":   sent.ID,
		"cli_ids":    pageIDs(cliPage),
		"cli_error":  errText(cliErr) + errText(cliDecodeErr),
		"cli_output": tail(string(cliOut), 300),
	}
	switch {
	case cliErr != nil || cliDecodeErr != nil:
		r.fail(cliCheck, "the CLI retained read failed: "+evidence["cli_error"].(string), evidence)
	case !hasEvent(cliPage, sent.ID):
		r.fail(cliCheck, fmt.Sprintf("the CLI retained read does not list the original event id %s", sent.ID), evidence)
	default:
		r.pass(cliCheck, "the CLI reads the archive by the original event id with scope=retained", evidence)
	}

	// The unread fact follows its event, no retired App badge survives, the
	// retired id no longer enumerates anything, and a third run moves nothing.
	badges, badgeErr := e.uiBadges(session)
	archiveUnread, archiveFound := badgeFor(badges, "historical")
	_, retiredBadge := badgeFor(badges, "agent_message")
	retiredStatus, retiredBody, retiredErr := e.getJSON("/api/v1/subscribers/"+session+"/apps/agent_message/events?scope=retained&limit=10", nil)
	retiredPage := wireEventPage{}
	if retiredErr == nil && retiredStatus < 300 {
		_ = json.Unmarshal(retiredBody, &retiredPage)
	}
	stop(gw)
	gw, err = start()
	restartIDs := []string{}
	restartErr := err
	if err == nil {
		e.gw = gw
		status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/apps/historical/events?scope=retained&limit=10", nil)
		if err != nil || status >= 300 {
			restartErr = fmt.Errorf("HTTP %d: %v", status, err)
		} else {
			var page wireEventPage
			if err := json.Unmarshal(body, &page); err != nil {
				restartErr = err
			} else {
				restartIDs = pageIDs(page)
			}
		}
	}
	evidence = map[string]any{
		"event_id":       sent.ID,
		"archive_unread": archiveUnread,
		"retired_badge":  retiredBadge,
		"retired_status": retiredStatus,
		"retired_ids":    pageIDs(retiredPage),
		"restart_ids":    restartIDs,
		"restart_error":  errText(restartErr) + errText(badgeErr),
		"badge_error":    errText(badgeErr),
		"first_page_ids": pageIDs(retained),
	}
	switch {
	case restartErr != nil || badgeErr != nil:
		r.fail(restartCheck, "the post-migration reads failed: "+evidence["restart_error"].(string), evidence)
	case !archiveFound || archiveUnread != 1:
		r.fail(restartCheck, fmt.Sprintf("expected the pre-existing unread fact to follow its event (found=%v unread=%d)", archiveFound, archiveUnread), evidence)
	case retiredBadge:
		r.fail(restartCheck, "a retired App badge survived the move", evidence)
	case retiredErr != nil || retiredStatus >= 300 || len(retiredPage.Events) != 0:
		r.fail(restartCheck, fmt.Sprintf("the retired id must keep a read grant that enumerates nothing, got status %d with %d events (%v)",
			retiredStatus, len(retiredPage.Events), errText(retiredErr)), evidence)
	case strings.Join(restartIDs, ",") != strings.Join(pageIDs(retained), ","):
		r.fail(restartCheck, fmt.Sprintf("a third run changed the archive: %v -> %v", pageIDs(retained), restartIDs), evidence)
	default:
		r.pass(restartCheck, "the unread fact followed its event into the archive, no retired App badge or row survived, and a third run moved nothing", evidence)
	}
}

// pageIDs lists one event page's ids for evidence and comparison.
func pageIDs(page wireEventPage) []string {
	ids := make([]string, 0, len(page.Events))
	for _, row := range page.Events {
		ids = append(ids, row.ID)
	}
	return ids
}

func readErr2(err error) bool {
	return err != nil
}

// ---------------------------------------------------------------------------
// evidence
// ---------------------------------------------------------------------------

func (r *runner) writeEvidence(e *env, rep report) {
	if e == nil || e.evidenceDir == "" {
		return
	}
	if e.gw != nil {
		if err := os.WriteFile(filepath.Join(e.evidenceDir, "gateway.log"), []byte(e.gw.logAll()), 0o644); err != nil {
			r.logf("write gateway log: %v", err)
		}
	}
	// Session evidence produced by the selected Runtime provider, plus whatever
	// AMG itself recorded under its own data directory.
	for _, source := range []struct {
		dir  string
		name string
	}{
		{filepath.Join(e.dataDir, "sessions"), "sessions"},
		{e.runtime.evidenceDir, "runtime-sessions"},
	} {
		if source.dir == "" {
			continue
		}
		entries, err := os.ReadDir(source.dir)
		if err != nil {
			continue
		}
		dest := filepath.Join(e.evidenceDir, source.name)
		if err := os.MkdirAll(dest, 0o755); err != nil {
			continue
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(source.dir, entry.Name()))
			if err != nil {
				continue
			}
			_ = os.WriteFile(filepath.Join(dest, entry.Name()), raw, 0o644)
		}
	}
	// Runtime-created sessions this run left alive, with their native entry, so
	// an operator can attach to and interact with the exact sessions the checks
	// observed instead of relying on the gateway registration alone.
	if len(e.retainedRuntimeSessions) > 0 {
		raw, err := json.MarshalIndent(e.retainedRuntimeSessions, "", "  ")
		if err == nil {
			if err := os.WriteFile(filepath.Join(e.evidenceDir, "retained-runtime-sessions.json"), raw, 0o644); err != nil {
				r.logf("write retained runtime sessions: %v", err)
			}
		}
	}
	// What happened to the native side of a session this run was asked to end:
	// an end that only reached the gateway is then distinguishable from one that
	// also reached the Runtime's own native session.
	if len(e.nativeRuntimeEnds) > 0 {
		raw, err := json.MarshalIndent(e.nativeRuntimeEnds, "", "  ")
		if err == nil {
			if err := os.WriteFile(filepath.Join(e.evidenceDir, "native-runtime-ends.json"), raw, 0o644); err != nil {
				r.logf("write native runtime ends: %v", err)
			}
		}
	}
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		r.logf("marshal report: %v", err)
		return
	}
	if err := os.WriteFile(filepath.Join(e.evidenceDir, "smoke-results.json"), raw, 0o644); err != nil {
		r.logf("write smoke results: %v", err)
	}
	r.logf("evidence written to %s", e.evidenceDir)
}

// ---------------------------------------------------------------------------
// declared-catalog template helpers
//
// Template ids, parameter paths and condition values are read from amg_catalog.
// Nothing here hardcodes a template id or invents a fallback template: when the
// declared catalog cannot express the check, the check is skipped with the
// declaration as evidence.
// ---------------------------------------------------------------------------

func (e *env) catalogApp(session, appID string) (wireApp, error) {
	raw, err := e.tool(session, "amg_catalog", map[string]any{"app_id": appID})
	if err != nil {
		return wireApp{}, err
	}
	var app wireApp
	if err := json.Unmarshal(raw, &app); err != nil {
		return wireApp{}, fmt.Errorf("decode catalog app %s: %w (%s)", appID, err, string(raw))
	}
	return app, nil
}

// templateParameters builds one value per declared parameter, chosen by the
// declared path suffix and declared type.
func templateParameters(tmpl wireTemplate) map[string]any {
	params := make(map[string]any, len(tmpl.Parameters))
	for _, field := range tmpl.Parameters {
		params[field.Path] = templateParamValue(field)
	}
	return params
}

func templateParamValue(field wireField) any {
	path := strings.ToLower(field.Path)
	switch {
	case strings.HasSuffix(path, "full_name"):
		return "arcadia/amg"
	case strings.HasSuffix(path, ".key"):
		return "TACO"
	case strings.HasSuffix(path, ".slug"):
		return "amg-smoke"
	case strings.HasSuffix(path, ".name"), strings.HasSuffix(path, ".title"):
		return "smoke"
	case field.Type == "number", field.Type == "integer":
		return 1
	case field.Type == "boolean":
		return true
	}
	return "smoke"
}

// conditionsMatchDeclaration checks that the expansion preserved every declared
// path/op and every literal value, substituting only placeholders.
func conditionsMatchDeclaration(declared, expanded []wireCondition) bool {
	if len(declared) != len(expanded) {
		return false
	}
	for i := range declared {
		if declared[i].Path != expanded[i].Path || declared[i].Op != expanded[i].Op {
			return false
		}
		if !strings.Contains(string(declared[i].Value), "{{") && string(declared[i].Value) != string(expanded[i].Value) {
			return false
		}
	}
	return true
}

// expansionVerdict validates one expansion against its declaration.
func expansionVerdict(tmpl wireTemplate, expanded wireValidate, params map[string]any) (bool, string) {
	if !expanded.Valid {
		return false, "template expansion did not report valid"
	}
	if len(expanded.Conditions) != len(tmpl.Conditions) {
		return false, fmt.Sprintf("template %s declares %d conditions but expansion returned %d",
			tmpl.ID, len(tmpl.Conditions), len(expanded.Conditions))
	}
	if !conditionsMatchDeclaration(tmpl.Conditions, expanded.Conditions) {
		return false, "expanded conditions do not match the declared paths, operators and literals"
	}
	for _, cond := range expanded.Conditions {
		if strings.Contains(string(cond.Value), "{{") {
			return false, fmt.Sprintf("condition %s kept an unsubstituted placeholder %s", cond.Path, string(cond.Value))
		}
	}
	for _, field := range tmpl.Parameters {
		used := false
		for _, cond := range tmpl.Conditions {
			if cond.Path == field.Path {
				used = true
			}
		}
		if !used {
			continue
		}
		wantRaw, err := json.Marshal(params[field.Path])
		if err != nil {
			return false, "marshal parameter " + field.Path + ": " + err.Error()
		}
		for _, cond := range expanded.Conditions {
			if cond.Path != field.Path {
				continue
			}
			var got, want any
			if err := json.Unmarshal(cond.Value, &got); err != nil {
				return false, fmt.Sprintf("condition %s holds invalid JSON %s", cond.Path, string(cond.Value))
			}
			if err := json.Unmarshal(wantRaw, &want); err != nil {
				return false, "decode parameter " + field.Path
			}
			if !sameJSON(got, want) {
				return false, fmt.Sprintf("parameter %s was substituted as %s instead of %s", field.Path, string(cond.Value), string(wantRaw))
			}
		}
	}
	return true, ""
}

// eventFieldValue resolves a declared field path against a candidate envelope
// type and payload, mirroring the documented path semantics (envelope fields by
// name, payload fields below data.).
func eventFieldValue(envelopeType string, payload map[string]any, path string) (any, bool) {
	switch path {
	case "type":
		return envelopeType, true
	case "app_id":
		return "github", true
	}
	parts := strings.Split(path, ".")
	if len(parts) < 2 || parts[0] != "data" {
		return nil, false
	}
	var current any = payload
	for _, part := range parts[1:] {
		object, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		current, ok = object[part]
		if !ok {
			return nil, false
		}
	}
	return current, true
}

// conditionsSatisfied evaluates the documented condition operators locally, so
// the exact-match check only runs when the payload really satisfies the expanded
// declaration. It mirrors Core semantics: exists reports presence, gte/lte
// compare numbers exactly, and prefix is string-only.
func conditionsSatisfied(conditions []wireCondition, envelopeType string, payload map[string]any) bool {
	for _, cond := range conditions {
		actual, present := eventFieldValue(envelopeType, payload, cond.Path)

		dec := json.NewDecoder(bytes.NewReader(cond.Value))
		dec.UseNumber()
		var expected any
		if err := dec.Decode(&expected); err != nil {
			return false
		}

		if cond.Op == "exists" {
			want, ok := expected.(bool)
			if !ok || present != want {
				return false
			}
			continue
		}
		if !present {
			return false
		}

		switch cond.Op {
		case "eq":
			if !conditionValuesEqual(actual, expected) {
				return false
			}
		case "in":
			list, ok := expected.([]any)
			if !ok {
				return false
			}
			found := false
			for _, item := range list {
				if conditionValuesEqual(actual, item) {
					found = true
				}
			}
			if !found {
				return false
			}
		case "gte", "lte":
			actualNumber, actualOK := conditionNumber(actual)
			boundNumber, boundOK := conditionNumber(expected)
			if !actualOK || !boundOK {
				return false
			}
			cmp := actualNumber.Cmp(boundNumber)
			if (cond.Op == "gte" && cmp < 0) || (cond.Op == "lte" && cmp > 0) {
				return false
			}
		case "prefix":
			prefix, ok := expected.(string)
			if !ok {
				return false
			}
			text, ok := actual.(string)
			if !ok || !strings.HasPrefix(text, prefix) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// conditionValuesEqual compares two JSON values, treating numbers numerically and
// everything else structurally. Numbers go through exact rationals, so a large
// integer never compares equal to its float64 neighbour.
func conditionValuesEqual(actual, expected any) bool {
	actualNumber, actualOK := conditionNumber(actual)
	expectedNumber, expectedOK := conditionNumber(expected)
	if actualOK || expectedOK {
		return actualOK && expectedOK && actualNumber.Cmp(expectedNumber) == 0
	}
	return sameJSON(actual, expected)
}

// conditionNumber renders a decoded JSON number as an exact rational; other JSON
// types report false.
func conditionNumber(v any) (*big.Rat, bool) {
	switch n := v.(type) {
	case json.Number:
		r, ok := new(big.Rat).SetString(n.String())
		return r, ok
	case float64:
		r, ok := new(big.Rat).SetString(strconv.FormatFloat(n, 'g', -1, 64))
		return r, ok
	case int:
		return new(big.Rat).SetInt64(int64(n)), true
	}
	return nil, false
}

// checkSubscribeFilterOperators holds the served filter schema to the runtime
// operator registry: a schema-following Agent must be able to express every
// operator the matcher accepts, on exactly the fields whose declared type can
// satisfy it, with the value shape the validator requires.
func (r *runner) checkSubscribeFilterOperators(entry map[string]any, fields []wireField) {
	const check = "schema.filter_operator_contract"
	input, ok := toolInputSchema(entry)
	if !ok {
		r.fail(check, "the subscribe entry declares no input object with properties", nil)
		return
	}
	compiled, err := compileInputSchema(input)
	if err != nil {
		r.fail(check, "compile the served subscribe schema: "+err.Error(), nil)
		return
	}
	validate := func(request string) error {
		arguments, err := jsonschema.UnmarshalJSON(strings.NewReader(request))
		if err != nil {
			return err
		}
		return compiled.Validate(arguments)
	}

	// Pick one numeric and one string field from the live catalog, so the
	// per-type derivation is checked against the catalog the gateway serves.
	numericPath, stringPath := "", ""
	stringEnum := ""
	for _, field := range fields {
		hasNumber, hasString := false, false
		switch field.Type {
		case "number", "integer":
			hasNumber = true
		case "string":
			hasString = true
		}
		if numericPath == "" && hasNumber {
			numericPath = field.Path
		}
		// Prefer a string field whose value stays open; an enum field's eq value
		// must come from its own enum.
		if hasString && (stringPath == "" || (stringEnum != "" && len(field.Enum) == 0)) {
			stringPath = field.Path
			stringEnum = ""
			if len(field.Enum) > 0 {
				stringEnum = string(field.Enum[0])
			}
		}
	}
	evidence := map[string]any{"numeric_path": numericPath, "string_path": stringPath, "string_enum": stringEnum}
	if numericPath == "" || stringPath == "" {
		r.fail(check, fmt.Sprintf("the served github catalog declares no numeric/string filter field (numeric=%q string=%q)", numericPath, stringPath), evidence)
		return
	}
	stringEq, stringIn := `"x"`, `["x"]`
	if stringEnum != "" {
		stringEq, stringIn = stringEnum, "["+stringEnum+"]"
	}
	values := map[string]string{
		"eq":     `"x"`,
		"in":     `["x"]`,
		"exists": `true`,
		"gte":    `2`,
		"lte":    `10`,
		"prefix": `"x"`,
	}
	// A numeric field holds eq/in/exists/gte/lte; a string field holds
	// eq/in/exists/prefix. Every registry operator is exercised on both.
	for _, op := range model.ConditionOperatorNames() {
		numericValue := values[op]
		switch op {
		case "eq":
			numericValue = `2`
		case "in":
			numericValue = `[2]`
		}
		numericRequest := fmt.Sprintf(`{"app":"github","filters":[{"path":%q,"op":%q,"value":%s}]}`, numericPath, op, numericValue)
		expectNumeric := op != "prefix"
		if expectNumeric && validate(numericRequest) != nil {
			r.fail(check, fmt.Sprintf("the served schema does not accept %s on the numeric field %s", op, numericPath), evidence)
			return
		}
		if !expectNumeric && validate(numericRequest) == nil {
			r.fail(check, fmt.Sprintf("the served schema accepts prefix on the numeric field %s", numericPath), evidence)
			return
		}
		stringValue := values[op]
		switch op {
		case "eq":
			stringValue = stringEq
		case "in":
			stringValue = stringIn
		}
		stringRequest := fmt.Sprintf(`{"app":"github","filters":[{"path":%q,"op":%q,"value":%s}]}`, stringPath, op, stringValue)
		expectString := op != "gte" && op != "lte"
		if expectString && validate(stringRequest) != nil {
			r.fail(check, fmt.Sprintf("the served schema does not accept %s on the string field %s", op, stringPath), evidence)
			return
		}
		if !expectString && validate(stringRequest) == nil {
			r.fail(check, fmt.Sprintf("the served schema accepts %s on the string field %s", op, stringPath), evidence)
			return
		}
	}
	// The app-independent filters property is the base every app branch narrows,
	// so it must publish the whole registry with each operator's value shape.
	properties, _ := input["properties"].(map[string]any)
	genericFilters, ok := properties["filters"]
	if !ok {
		r.fail(check, "the served subscribe schema declares no app-independent filters property", evidence)
		return
	}
	genericRaw, err := json.Marshal(genericFilters)
	if err != nil {
		r.fail(check, "serialize the app-independent filters schema: "+err.Error(), evidence)
		return
	}
	genericDocument, err := jsonschema.UnmarshalJSON(bytes.NewReader(genericRaw))
	if err != nil {
		r.fail(check, "decode the app-independent filters schema: "+err.Error(), evidence)
		return
	}
	genericCompiler := jsonschema.NewCompiler()
	if err := genericCompiler.AddResource("filters.json", genericDocument); err != nil {
		r.fail(check, "load the app-independent filters schema: "+err.Error(), evidence)
		return
	}
	generic, err := genericCompiler.Compile("filters.json")
	if err != nil {
		r.fail(check, "compile the app-independent filters schema: "+err.Error(), evidence)
		return
	}
	validateFilters := func(filters string) error {
		value, err := jsonschema.UnmarshalJSON(strings.NewReader(filters))
		if err != nil {
			return err
		}
		return generic.Validate(value)
	}
	for _, op := range model.ConditionOperatorNames() {
		item := fmt.Sprintf(`[{"path":"data.anything","op":%q,"value":%s}]`, op, values[op])
		if err := validateFilters(item); err != nil {
			r.fail(check, fmt.Sprintf("the app-independent filter schema does not accept %s: %v", op, err), evidence)
			return
		}
	}
	badTypes := map[string]string{
		"gte with a string bound":  `[{"path":"data.anything","op":"gte","value":"2"}]`,
		"prefix with a number":     `[{"path":"data.anything","op":"prefix","value":2}]`,
		"exists with a string":     `[{"path":"data.anything","op":"exists","value":"yes"}]`,
		"an unregistered operator": `[{"path":"data.anything","op":"contains","value":1}]`,
	}
	for description, filters := range badTypes {
		if validateFilters(filters) == nil {
			r.fail(check, "the app-independent filter schema accepted "+description, evidence)
			return
		}
	}
	// A prefix value must also satisfy the field's own enum, exactly as the
	// runtime validator requires: the github event type is an enum, so a prefix
	// that is a declared type stays usable while a prefix outside the enum is
	// refused by both surfaces.
	if validate(`{"app":"github","filters":[{"path":"type","op":"prefix","value":"issues.opened"}]}`) != nil {
		r.fail(check, "the served schema rejects a prefix that is a declared event type", evidence)
		return
	}
	if validate(`{"app":"github","filters":[{"path":"type","op":"prefix","value":"issue."}]}`) == nil {
		r.fail(check, "the served schema accepts a prefix outside the declared event type enum, which the runtime refuses", evidence)
		return
	}
	r.pass(check, fmt.Sprintf("the served filter schema accepts every runtime operator on the fields that can satisfy it (gte/lte on %s, prefix on %s) and rejects the operators and value shapes the runtime refuses", numericPath, stringPath), evidence)
}

// toolInputSchema returns the input object of one served tool definition.
func toolInputSchema(entry map[string]any) (map[string]any, bool) {
	for _, key := range []string{"inputSchema", "input_schema", "schema"} {
		candidate, ok := entry[key].(map[string]any)
		if !ok {
			continue
		}
		if _, ok := candidate["properties"].(map[string]any); ok {
			return candidate, true
		}
	}
	return nil, false
}

// compileInputSchema compiles one served input schema with the real JSON Schema
// library a consumer host uses, so a check can validate request documents against
// the contract the gateway publishes.
func compileInputSchema(input map[string]any) (*jsonschema.Schema, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("tool.json", document); err != nil {
		return nil, err
	}
	return compiler.Compile("tool.json")
}
