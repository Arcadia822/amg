package smokelib

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// Inbox: app-owned instances, independent publish, protected receive
//
// The receiver token is a bearer credential. It travels only in the
// Authorization header, or through the CLI token file, and is never a tool
// argument, a URL part, a body field, a log line or an evidence value: every
// comparison here records a redacted fingerprint instead of the secret.
// ---------------------------------------------------------------------------

// wireAppResource is the public, secret-free resource record of an App: the
// shape amg_inbox_create returns under "inbox" and discovery reports.
type wireAppResource struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Channel   string          `json:"channel"`
	OwnerID   string          `json:"owner_id"`
	Delivery  json.RawMessage `json:"delivery"`
	Status    string          `json:"status,omitempty"`
	CreatedAt time.Time       `json:"created_at,omitempty"`
}

// wireInboxCreate is the amg_inbox_create result: the created resource plus the
// receiver token, returned at top level on creation only.
type wireInboxCreate struct {
	Inbox wireAppResource `json:"inbox"`
	Token string          `json:"token"`
}

// inboxChecks are the caller-visible Inbox guarantees this program asserts.
var inboxChecks = []string{
	"inbox.create_returns_key",
	"inbox.discovery_secret_free",
	"inbox.subscribe_requires_bearer",
	"inbox.address_is_the_canonical_channel",
	"inbox.no_token_tool_parameter",
	"inbox.external_publish_delivered",
	"inbox.history_cursor_pages_with_key",
	"inbox.open_full_body",
	"inbox.multiple_receivers_and_token_denial",
	"inbox.management_credential_reveal",
	"inbox.duplicate_scoped_per_inbox",
	"inbox.ended_receiver_new_session",
	"inbox.token_never_logged",
}

// inboxContext carries the identities and records the Inbox checks share. Both
// receiver tokens live here for the duration of the checks only.
type inboxContext struct {
	creator      string
	second       string
	reader       string
	continuation string
	primary      wireInboxCreate
	other        wireInboxCreate
}

// tokenFingerprint redacts a credential for evidence: never the value itself.
func tokenFingerprint(secret string) string {
	if secret == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(secret))
	return fmt.Sprintf("sha256:%x", sum[:6])
}

// inboxSubscribeArgs builds the standard in-session receive of one Inbox
// resource. The approved contract locates the resource with a data.inbox_id eq
// filter, which is one of its two accepted spellings; the credential travels in
// the Authorization header and is never part of these arguments.
func inboxSubscribeArgs(inbox wireAppResource, enableNotify bool) map[string]any {
	return inSessionArgs("inbox", enableNotify, []any{eqCondition("data.inbox_id", inbox.ID)})
}

// inboxSubscribeArgsWithChannel restates the authorized canonical channel on the
// top-level field, the other accepted spelling: the contract allows it only while
// it agrees with the resource the filter authorizes.
func inboxSubscribeArgsWithChannel(inbox wireAppResource, channel string, enableNotify bool) map[string]any {
	args := inboxSubscribeArgs(inbox, enableNotify)
	if channel != "" {
		args[subscribeChannelArg] = channel
	}
	return args
}

// filterValue decodes one filter's literal value.
func filterValue(condition wireCondition) string {
	var value string
	if json.Unmarshal(condition.Value, &value) != nil {
		return ""
	}
	return value
}

// schemaProperty returns one declared input property of a tool-schemas entry.
func schemaProperty(entry map[string]any, key string) (any, bool) {
	input, ok := entry["inputSchema"].(map[string]any)
	if !ok {
		return nil, false
	}
	properties, ok := input["properties"].(map[string]any)
	if !ok {
		return nil, false
	}
	value, ok := properties[key]
	return value, ok
}

// toolAuthorized calls a session tool with the documented bearer credential and
// returns the raw status, so 401/403 behaviour can be asserted instead of being
// flattened into one error.
func (e *env) toolAuthorized(session, name string, args any, bearer string) (int, []byte, error) {
	if args == nil {
		args = map[string]any{}
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return 0, nil, err
	}
	headers := map[string]string{"X-AMG-Session-ID": session}
	if bearer != "" {
		headers["Authorization"] = "Bearer " + bearer
	}
	return e.do(http.MethodPost, "/api/v1/tools/"+name, raw, headers)
}

// toolAuthorizedValue decodes one successful authorized tool call.
func (e *env) toolAuthorizedValue(session, name string, args any, bearer string) (json.RawMessage, error) {
	status, body, err := e.toolAuthorized(session, name, args, bearer)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("tool %s returned HTTP %d: %s", name, status, errorText(body))
	}
	return json.RawMessage(body), nil
}

// postEvent delivers an independent, non-model envelope through the generic
// event route. No session and no receiving token are involved: an external sender
// does exactly this.
func (e *env) postEvent(envelope map[string]any) (wireEvent, int, []byte, error) {
	raw, err := json.Marshal(envelope)
	if err != nil {
		return wireEvent{}, 0, nil, err
	}
	status, body, err := e.do(http.MethodPost, "/api/v1/events", raw, nil)
	if err != nil {
		return wireEvent{}, status, body, err
	}
	if status >= 300 {
		return wireEvent{}, status, body, fmt.Errorf("event route rejected with HTTP %d: %s", status, errorText(body))
	}
	var event wireEvent
	if err := json.Unmarshal(body, &event); err != nil {
		return wireEvent{}, status, body, fmt.Errorf("decode event response: %w (%s)", err, string(body))
	}
	return event, status, body, nil
}

// inboxEnvelope builds the independent-sender body for one Inbox message, in the
// shape the instance's public delivery recipe declares under amg.message.v1.
func inboxEnvelope(inboxID, messageID, content, from string) map[string]any {
	msgData := map[string]any{
		"message_id": messageID,
	}
	if from != "" {
		msgData["from"] = from
	}
	return map[string]any{
		"app_id":    "inbox",
		"type":      "inbox.message",
		"dedup_key": inboxID + ":" + messageID,
		"data": map[string]any{
			"format":   "amg.message.v1",
			"inbox_id": inboxID,
			"message": map[string]any{
				"title":   "",
				"content": content,
				"data":    msgData,
			},
		},
	}
}

// writeTokenFile stores a receiver token in a private file outside the
// repository, so the documented CLI token-file path can be exercised without the
// secret ever becoming an argument.
func (e *env) writeTokenFile(name, token string) (string, error) {
	path := filepath.Join(e.root, name)
	if err := os.WriteFile(path, []byte(token), 0o600); err != nil {
		return "", err
	}
	return path, nil
}

// inboxSubtreeContains reports whether a secret appears inside the create
// response's public instance object.
func inboxSubtreeContains(raw []byte, secret string) bool {
	if secret == "" {
		return false
	}
	var wrapper map[string]any
	if json.Unmarshal(raw, &wrapper) != nil {
		return false
	}
	subtree, err := json.Marshal(wrapper["inbox"])
	if err != nil {
		return false
	}
	return strings.Contains(string(subtree), secret)
}

// namedInbox is one Inbox a scenario created for itself. The receiver token is
// private runtime state: it travels only as the request's Authorization header,
// and evidence carries the redacted fingerprint instead.
type namedInbox struct {
	ID      string
	Channel string
	Name    string
	Token   string
}

// evidence reports the Inbox without its credential, so a report can name the
// address it used and never the secret that authorizes reading it.
func (b namedInbox) evidence() map[string]any {
	return map[string]any{
		"inbox_id": b.ID,
		"channel":  b.Channel,
		"name":     b.Name,
		"token":    tokenFingerprint(b.Token),
	}
}

// createNamedInbox creates one named Inbox on behalf of a registered creator and
// keeps its receiver token in memory only.
func (r *runner) createNamedInbox(e *env, creator, name string) (namedInbox, error) {
	raw, err := e.toolAuthorizedValue(creator, "amg_inbox_create", map[string]any{"name": name}, "")
	if err != nil {
		return namedInbox{}, err
	}
	var created wireInboxCreate
	if err := json.Unmarshal(raw, &created); err != nil {
		return namedInbox{}, fmt.Errorf("decode amg_inbox_create: %w", err)
	}
	if created.Inbox.ID == "" || created.Inbox.Channel == "" || created.Token == "" {
		return namedInbox{}, fmt.Errorf("amg_inbox_create returned an incomplete instance (id=%q channel=%q token=%v)",
			created.Inbox.ID, created.Inbox.Channel, created.Token != "")
	}
	return namedInbox{
		ID:      created.Inbox.ID,
		Channel: created.Inbox.Channel,
		Name:    created.Inbox.Name,
		Token:   created.Token,
	}, nil
}

// subscribeNamedInbox subscribes one session to a named Inbox with the Inbox's
// own token. Owner, Harness and workspace travel as the caller's registered
// profile, never as a tool argument.
func (e *env) subscribeNamedInbox(session string, inbox namedInbox, notify bool) (wireSubscription, error) {
	args := map[string]any{subscribeAppArg: "inbox", subscribeChannelArg: inbox.Channel}
	if notify {
		args[subscribeNotifyArg] = true
	}
	raw, err := e.toolAuthorizedValue(session, "amg_subscribe", args, inbox.Token)
	if err != nil {
		return wireSubscription{}, err
	}
	var sub wireSubscription
	if err := json.Unmarshal(raw, &sub); err != nil {
		return wireSubscription{}, fmt.Errorf("decode subscription: %w (%s)", err, string(raw))
	}
	return sub, nil
}

// receiveNamedInbox reads the named Inbox's received events as one subscribed
// session, with the token the receive is authorized by.
func (e *env) receiveNamedInbox(session string, inbox namedInbox, limit int) (wireEventPage, error) {
	raw, err := e.toolAuthorizedValue(session, "amg_app",
		map[string]any{"app_id": "inbox", "limit": limit}, inbox.Token)
	if err != nil {
		return wireEventPage{}, err
	}
	var page wireEventPage
	if err := json.Unmarshal(raw, &page); err != nil {
		return wireEventPage{}, fmt.Errorf("decode inbox events: %w (%s)", err, string(raw))
	}
	return page, nil
}

// retainNamedInbox reads the named Inbox's retained events under its token: the
// one read that does not need a subscription, and the read a receiver uses to
// prove what its address actually holds.
func (e *env) retainNamedInbox(session string, inbox namedInbox, limit int) (wireEventPage, error) {
	raw, err := e.toolAuthorizedValue(session, "amg_app",
		map[string]any{"app_id": "inbox", "scope": "retained", "limit": limit}, inbox.Token)
	if err != nil {
		return wireEventPage{}, err
	}
	var page wireEventPage
	if err := json.Unmarshal(raw, &page); err != nil {
		return wireEventPage{}, fmt.Errorf("decode retained inbox events: %w (%s)", err, string(raw))
	}
	return page, nil
}

// openEnvelope decodes the event envelope that amg_open returns as content text.
func openEnvelope(content string) (map[string]any, error) {
	var envelope struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal([]byte(content), &envelope); err == nil && envelope.Data != nil {
		return envelope.Data, nil
	}
	var direct map[string]any
	if err := json.Unmarshal([]byte(content), &direct); err == nil {
		return direct, nil
	}
	return nil, errors.New("open content is not valid JSON data")
}

// awaitInboxEvent polls the receiving session's credentialed Inbox page until it
// holds the event and returns the delivered row, so the caller can assert the
// canonical envelope that receiver actually received.
func (r *runner) awaitInboxEvent(e *env, session, eventID, bearer string, timeout time.Duration) (bool, wireEventRow, string) {
	delivered, row := false, wireEventRow{}
	_, detail := pollUntil(time.Now().Add(timeout), 500*time.Millisecond, func() (bool, string) {
		page, err := e.uiEventsAuthorized(session, "inbox", 50, bearer)
		if err != nil {
			return false, "read inbox events: " + err.Error()
		}
		row, delivered = findEvent(page, eventID)
		if !delivered {
			return false, "the receiving session does not hold the event yet"
		}
		return true, "delivered"
	})
	return delivered, row, detail
}

// checkInbox proves the caller-visible Inbox contract on the real gateway: one
// dedicated create tool that returns the receiver token once, token-free
// discovery, independent non-model publish, bearer-protected receive and read,
// multiple receivers, continuation in a new session on the same address, and
// dedup scoped to inbox plus message id.
func (r *runner) checkInbox(e *env) {
	if !r.group("inbox.protected_app") {
		return
	}
	blocked := func(reason string) {
		r.unconfirmedAll(reason, inboxChecks...)
	}
	ctx := &inboxContext{
		creator:      "smoke-sess-inbox-creator",
		second:       "smoke-sess-inbox-second",
		reader:       "smoke-sess-inbox-reader",
		continuation: "smoke-sess-inbox-continuation",
	}
	for _, session := range []struct{ id, title string }{
		{ctx.creator, "Smoke Inbox creator receiver"},
		{ctx.second, "Smoke Inbox second receiver"},
		{ctx.reader, "Smoke Inbox history reader"},
	} {
		if _, err := e.registerSession(session.id, session.title); err != nil {
			blocked("register " + session.id + " failed: " + err.Error())
			return
		}
	}

	// ---- creation ----------------------------------------------------------
	const createCheck = "inbox.create_returns_key"
	primaryRaw, primaryErr := e.toolAuthorizedValue(ctx.creator, "amg_inbox_create",
		map[string]any{"name": "Smoke Inbox primary"}, "")
	otherRaw, otherErr := e.toolAuthorizedValue(ctx.second, "amg_inbox_create",
		map[string]any{"name": "Smoke Inbox secondary"}, "")
	createEvidence := map[string]any{
		"primary_error":   errText(primaryErr),
		"secondary_error": errText(otherErr),
	}
	if primaryErr != nil || otherErr != nil {
		r.fail(createCheck, "amg_inbox_create failed: "+errText(primaryErr)+errText(otherErr), createEvidence)
		blocked("no Inbox instance was created")
		return
	}
	if err := json.Unmarshal(primaryRaw, &ctx.primary); err != nil {
		r.fail(createCheck, "decode the create result: "+err.Error(), map[string]any{"body": string(primaryRaw)})
		blocked("the create result could not be decoded")
		return
	}
	if err := json.Unmarshal(otherRaw, &ctx.other); err != nil {
		r.fail(createCheck, "decode the second create result: "+err.Error(), map[string]any{"body": string(otherRaw)})
		blocked("the second create result could not be decoded")
		return
	}
	createEvidence["primary"] = map[string]any{
		"inbox":        ctx.primary.Inbox,
		"token":        tokenFingerprint(ctx.primary.Token),
		"token_length": len(ctx.primary.Token),
	}
	createEvidence["secondary"] = map[string]any{
		"inbox":        ctx.other.Inbox,
		"token":        tokenFingerprint(ctx.other.Token),
		"token_length": len(ctx.other.Token),
	}
	createEvidence["public_instance_holds_token"] = inboxSubtreeContains(primaryRaw, ctx.primary.Token)
	switch {
	case ctx.primary.Inbox.ID == "" || ctx.primary.Inbox.Channel == "" || len(ctx.primary.Inbox.Delivery) == 0:
		r.fail(createCheck, fmt.Sprintf("the created instance is incomplete (id=%q channel=%q delivery=%s)",
			ctx.primary.Inbox.ID, ctx.primary.Inbox.Channel, string(ctx.primary.Inbox.Delivery)), createEvidence)
		blocked("the created Inbox has no address")
		return
	case ctx.primary.Token == "" || ctx.other.Token == "":
		r.fail(createCheck, "amg_inbox_create did not return a receiver token", createEvidence)
		blocked("no receiver token was returned")
		return
	case ctx.primary.Token == ctx.other.Token:
		r.fail(createCheck, "two Inbox instances were created with the same receiver token", createEvidence)
		blocked("the receiver tokens are not instance-scoped")
		return
	case inboxSubtreeContains(primaryRaw, ctx.primary.Token):
		r.fail(createCheck, "the public instance object repeats the receiver token", createEvidence)
		blocked("the create result leaks the token inside the instance")
		return
	}
	r.pass(createCheck, fmt.Sprintf("amg_inbox_create returned instance %s with channel %s and a receiver token once, outside the public instance object",
		ctx.primary.Inbox.ID, ctx.primary.Inbox.Channel), createEvidence)

	// ---- discovery ---------------------------------------------------------
	const discoveryCheck = "inbox.discovery_secret_free"
	appsStatus, appsBody, appsErr := e.getJSON("/api/v1/apps", nil)
	catalogRaw, catalogErr := e.tool(ctx.reader, "amg_catalog", map[string]any{"app_id": "inbox"})
	discoveryEvidence := map[string]any{
		"apps_status":   appsStatus,
		"apps_error":    errText(appsErr),
		"catalog_error": errText(catalogErr),
		"instance_id":   ctx.primary.Inbox.ID,
		"channel":       ctx.primary.Inbox.Channel,
		"apps_bytes":    len(appsBody),
	}
	switch {
	case appsErr != nil || catalogErr != nil:
		r.fail(discoveryCheck, "reading discovery failed: "+errText(appsErr)+errText(catalogErr), discoveryEvidence)
	case appsStatus >= 300:
		r.fail(discoveryCheck, fmt.Sprintf("GET /api/v1/apps answered HTTP %d", appsStatus), discoveryEvidence)
	case !strings.Contains(string(appsBody), ctx.primary.Inbox.ID) || !strings.Contains(string(appsBody), ctx.primary.Inbox.Channel):
		r.fail(discoveryCheck, "the public catalog does not publish the Inbox instance id and channel", discoveryEvidence)
	case !strings.Contains(string(appsBody), ctx.primary.Inbox.Name):
		r.fail(discoveryCheck, "the public catalog does not publish the Inbox display name", discoveryEvidence)
	case !strings.Contains(string(appsBody), "delivery"):
		r.fail(discoveryCheck, "the public catalog does not publish the independent-delivery recipe", discoveryEvidence)
	case strings.Contains(string(appsBody), ctx.primary.Token) || strings.Contains(string(appsBody), ctx.other.Token):
		r.fail(discoveryCheck, "the public catalog leaks a receiver token", discoveryEvidence)
	case strings.Contains(string(catalogRaw), ctx.primary.Token) || strings.Contains(string(catalogRaw), ctx.other.Token):
		r.fail(discoveryCheck, "amg_catalog leaks a receiver token", discoveryEvidence)
	default:
		r.pass(discoveryCheck, "generic discovery publishes the Inbox instance id, name, channel and delivery recipe without any credential", discoveryEvidence)
	}

	// ---- protected receive -------------------------------------------------
	const bearerCheck = "inbox.subscribe_requires_bearer"
	beforeSubs, beforeErr := e.allSubscriptions("")
	primaryFilter := inboxSubscribeArgs(ctx.primary.Inbox, false)
	missingStatus, missingBody, missingErr := e.toolAuthorized(ctx.creator, "amg_subscribe", primaryFilter, "")
	wrongStatus, wrongBody, wrongErr := e.toolAuthorized(ctx.creator, "amg_subscribe", primaryFilter, "amg_inb_wrong")
	foreignStatus, foreignBody, foreignErr := e.toolAuthorized(ctx.creator, "amg_subscribe", primaryFilter, ctx.other.Token)
	grantedRaw, grantedErr := e.toolAuthorizedValue(ctx.creator, "amg_subscribe", primaryFilter, ctx.primary.Token)
	var granted wireSubscription
	grantedDecodeErr := error(nil)
	if grantedErr == nil {
		grantedDecodeErr = json.Unmarshal(grantedRaw, &granted)
	}
	afterSubs, afterErr := e.allSubscriptions("")
	bearerEvidence := map[string]any{
		"missing_status":    missingStatus,
		"missing_error":     errorText(missingBody),
		"wrong_status":      wrongStatus,
		"wrong_error":       errorText(wrongBody),
		"foreign_status":    foreignStatus,
		"foreign_error":     errorText(foreignBody),
		"grant_error":       errText(grantedErr) + errText(grantedDecodeErr),
		"granted":           granted,
		"inbox_id":          ctx.primary.Inbox.ID,
		"canonical_channel": ctx.primary.Inbox.Channel,
		"before":            len(beforeSubs),
		"after":             len(afterSubs),
		"probe_errors":      errText(beforeErr) + errText(missingErr) + errText(wrongErr) + errText(foreignErr) + errText(afterErr),
		"token":             tokenFingerprint(ctx.primary.Token),
		"foreign_token":     tokenFingerprint(ctx.other.Token),
	}
	switch {
	case bearerEvidence["probe_errors"].(string) != "":
		r.fail(bearerCheck, "a credential probe failed at the transport: "+bearerEvidence["probe_errors"].(string), bearerEvidence)
	case missingStatus != http.StatusUnauthorized:
		r.fail(bearerCheck, fmt.Sprintf("a receive without a token must be refused with 401, got %d %s",
			missingStatus, errorText(missingBody)), bearerEvidence)
	case wrongStatus != http.StatusForbidden:
		r.fail(bearerCheck, fmt.Sprintf("a wrong token must be refused with 403, got %d %s",
			wrongStatus, errorText(wrongBody)), bearerEvidence)
	case foreignStatus != http.StatusForbidden:
		r.fail(bearerCheck, fmt.Sprintf("another Inbox's token must be refused with 403, got %d %s",
			foreignStatus, errorText(foreignBody)), bearerEvidence)
	case grantedErr != nil || grantedDecodeErr != nil:
		r.fail(bearerCheck, "the creator's own token was refused: "+errText(grantedErr)+errText(grantedDecodeErr), bearerEvidence)
	case granted.App != "inbox" || granted.Mode != modeInSession:
		r.fail(bearerCheck, fmt.Sprintf("the granted record is app=%q mode=%q", granted.App, granted.Mode), bearerEvidence)
	case granted.Channel != ctx.primary.Inbox.Channel:
		r.fail(bearerCheck, fmt.Sprintf("the granted record stores channel %q instead of the authorized canonical channel %q",
			granted.Channel, ctx.primary.Inbox.Channel), bearerEvidence)
	case len(granted.Filters) != 1 || granted.Filters[0].Path != "data.inbox_id" || granted.Filters[0].Op != "eq" ||
		filterValue(granted.Filters[0]) != ctx.primary.Inbox.ID:
		r.fail(bearerCheck, fmt.Sprintf("the granted record does not filter data.inbox_id eq %s: %+v",
			ctx.primary.Inbox.ID, granted.Filters), bearerEvidence)
	case len(afterSubs) != len(beforeSubs)+1:
		r.fail(bearerCheck, fmt.Sprintf("the denied attempts changed the subscription count %d -> %d", len(beforeSubs), len(afterSubs)), bearerEvidence)
	default:
		r.pass(bearerCheck, "the creator is not exempt: receive needs the bearer token plus a named Inbox address, a wrong or cross-Inbox token is refused with 403, and the refused attempts created nothing", bearerEvidence)
	}

	// ---- the address is the named Inbox channel ----------------------------
	// A named Inbox is addressed either by its canonical inbox.<id> channel or by
	// a data.inbox_id eq filter naming the same resource. Both spellings must be
	// authorized by that Inbox's token, a disagreement between them is refused, and
	// no address at all grants nothing.
	const addressCheck = "inbox.address_is_the_canonical_channel"
	channelOnly := inSessionArgs("inbox", false, nil)
	channelOnly[subscribeChannelArg] = ctx.primary.Inbox.Channel
	channelOnlyStatus, channelOnlyBody, channelOnlyErr := e.toolAuthorized(ctx.creator, "amg_subscribe", channelOnly, ctx.primary.Token)
	var channelOnlySub wireSubscription
	channelOnlyDecodeErr := error(nil)
	if channelOnlyErr == nil && channelOnlyStatus < 300 {
		channelOnlyDecodeErr = json.Unmarshal(channelOnlyBody, &channelOnlySub)
	}
	agreedStatus, agreedBody, agreedErr := e.toolAuthorized(ctx.creator, "amg_subscribe",
		inboxSubscribeArgsWithChannel(ctx.primary.Inbox, ctx.primary.Inbox.Channel, false), ctx.primary.Token)
	mismatchStatus, mismatchBody, mismatchErr := e.toolAuthorized(ctx.creator, "amg_subscribe",
		inboxSubscribeArgs(ctx.other.Inbox, false), ctx.primary.Token)
	foreignChannelStatus, foreignChannelBody, foreignChannelErr := e.toolAuthorized(ctx.creator, "amg_subscribe",
		map[string]any{subscribeAppArg: "inbox", subscribeChannelArg: ctx.other.Inbox.Channel}, ctx.primary.Token)
	noAddressStatus, noAddressBody, noAddressErr := e.toolAuthorized(ctx.creator, "amg_subscribe",
		inSessionArgs("inbox", false, nil), ctx.primary.Token)
	addressEvidence := map[string]any{
		"channel_only_status":    channelOnlyStatus,
		"channel_only_error":     errorText(channelOnlyBody),
		"channel_only_record":    channelOnlySub,
		"channel_only_decode":    errText(channelOnlyDecodeErr),
		"agreed_status":          agreedStatus,
		"agreed_error":           errorText(agreedBody),
		"mismatch_status":        mismatchStatus,
		"mismatch_error":         errorText(mismatchBody),
		"foreign_channel_status": foreignChannelStatus,
		"foreign_channel_error":  errorText(foreignChannelBody),
		"no_address_status":      noAddressStatus,
		"no_address_error":       errorText(noAddressBody),
		"probe_errors": errText(channelOnlyErr) + errText(agreedErr) + errText(mismatchErr) +
			errText(foreignChannelErr) + errText(noAddressErr),
		"canonical_channel": ctx.primary.Inbox.Channel,
		"inbox_id":          ctx.primary.Inbox.ID,
	}
	switch {
	case addressEvidence["probe_errors"].(string) != "":
		r.fail(addressCheck, "an address probe failed at the transport: "+addressEvidence["probe_errors"].(string), addressEvidence)
	case channelOnlyStatus >= 300 || channelOnlyDecodeErr != nil:
		r.fail(addressCheck, fmt.Sprintf("the canonical inbox.<id> channel with its token was refused (HTTP %d): %s",
			channelOnlyStatus, errorText(channelOnlyBody)+errText(channelOnlyDecodeErr)), addressEvidence)
	case channelOnlySub.Channel != ctx.primary.Inbox.Channel:
		r.fail(addressCheck, fmt.Sprintf("the channel-addressed record kept channel %q, not %q", channelOnlySub.Channel, ctx.primary.Inbox.Channel), addressEvidence)
	case agreedStatus >= 300:
		r.fail(addressCheck, fmt.Sprintf("a data.inbox_id filter with the agreeing canonical channel was refused (HTTP %d): %s",
			agreedStatus, errorText(agreedBody)), addressEvidence)
	case mismatchStatus < 300:
		r.fail(addressCheck, "app=inbox accepted a filter naming another Inbox under this token", addressEvidence)
	case foreignChannelStatus < 300:
		r.fail(addressCheck, "app=inbox accepted another Inbox's canonical channel under this token", addressEvidence)
	case noAddressStatus < 300:
		r.fail(addressCheck, "app=inbox accepted an argument set with no Inbox address at all", addressEvidence)
	default:
		r.pass(addressCheck, "a named Inbox is addressed by its canonical inbox.<id> channel or an agreeing data.inbox_id filter, while a mismatched filter, another Inbox's channel and a missing address are all refused", addressEvidence)
	}

	// ---- no tool parameter can carry the token -----------------------------
	const parameterCheck = "inbox.no_token_tool_parameter"
	schemaStatus, _, schemaErr := e.getJSON("/api/v1/tool-schemas", nil)
	declaredSecrets := []string{}
	for _, name := range []string{"amg_inbox_create", "amg_subscribe", "amg_app", "amg_open", "amg_subscriptions"} {
		entry, _, entryErr := e.toolSchema(name)
		if entryErr != nil {
			declaredSecrets = append(declaredSecrets, name+": "+entryErr.Error())
			continue
		}
		for _, key := range []string{"token", "authorization", "bearer", "token_file", "credential"} {
			if _, ok := schemaProperty(entry, key); ok {
				declaredSecrets = append(declaredSecrets, name+"."+key)
			}
		}
	}
	argProbe := inboxSubscribeArgs(ctx.primary.Inbox, false)
	argProbe["token"] = ctx.primary.Token
	argStatus, argBody, argErr := e.toolAuthorized(ctx.creator, "amg_subscribe", argProbe, ctx.primary.Token)
	parameterEvidence := map[string]any{
		"schema_status":   schemaStatus,
		"schema_error":    errText(schemaErr),
		"declared":        declaredSecrets,
		"argument_status": argStatus,
		"argument_error":  errorText(argBody),
		"argument_probe":  errText(argErr),
	}
	switch {
	case schemaErr != nil || schemaStatus >= 300:
		r.fail(parameterCheck, "the published tool schemas could not be read: "+errText(schemaErr), parameterEvidence)
	case len(declaredSecrets) > 0:
		r.fail(parameterCheck, "a tool schema declares a credential parameter: "+strings.Join(declaredSecrets, ", "), parameterEvidence)
	case argErr != nil:
		r.fail(parameterCheck, "the argument probe failed at the transport: "+argErr.Error(), parameterEvidence)
	case argStatus < 300:
		r.fail(parameterCheck, "amg_subscribe accepted a token field in its arguments", parameterEvidence)
	default:
		r.pass(parameterCheck, fmt.Sprintf("no published tool schema declares a credential parameter and passing one is refused (HTTP %d)", argStatus), parameterEvidence)
	}

	// ---- independent publish and delivery ----------------------------------
	const publishCheck = "inbox.external_publish_delivered"
	firstContent := "smoke inbox external publish"
	firstMessage := "report-1"
	event, publishStatus, publishRaw, publishErr := e.postEvent(inboxEnvelope(ctx.primary.Inbox.ID, firstMessage, firstContent, "ci-worker"))
	// Publication is public by design and reading is not: a sender that presents no
	// readable credential receives the admission facts of the event it published
	// (its stable id, App, type, channel and dedup key) and never the summary or
	// Data of a protected App's stored event. The delivered envelope is read back
	// with the receiver's own credential.
	admission := map[string]any{}
	admissionDecodeErr := json.Unmarshal(publishRaw, &admission)
	delivered, deliveredRow, deliveryDetail := false, wireEventRow{}, "no event"
	if publishErr == nil {
		delivered, deliveredRow, deliveryDetail = r.awaitInboxEvent(e, ctx.creator, event.ID, ctx.primary.Token, 20*time.Second)
	}
	badges, badgeErr := e.uiBadgesAuthorized(ctx.creator, ctx.primary.Token)
	unread, _ := badgeFor(badges, "inbox")
	publishEvidence := map[string]any{
		"status":          publishStatus,
		"publish_error":   errText(publishErr),
		"admission":       admission,
		"admission_error": errText(admissionDecodeErr),
		"event":           event,
		"delivered":       delivered,
		"delivered_row":   deliveredRow,
		"delivery_probe":  deliveryDetail,
		"unread":          unread,
		"badge_error":     errText(badgeErr),
		"body":            tail(string(publishRaw), 400),
	}
	// External unauthenticated publishers must not supply a system 'from'
	spoofedFrom := map[string]any{
		"app_id":    "inbox",
		"type":      "inbox.message",
		"dedup_key": ctx.primary.Inbox.ID + ":spoofed-1",
		"data": map[string]any{
			"format":   "amg.message.v1",
			"inbox_id": ctx.primary.Inbox.ID,
			"from":     "spoofed-sender",
			"message": map[string]any{
				"content": "spoofed from text",
			},
		},
	}
	_, spoofedStatus, _, spoofedErr := e.postEvent(spoofedFrom)
	// Legacy flat format without amg.message.v1 message object must be rejected
	legacyFlat := map[string]any{
		"app_id":    "inbox",
		"type":      "inbox.message",
		"dedup_key": ctx.primary.Inbox.ID + ":legacy-1",
		"data": map[string]any{
			"inbox_id": ctx.primary.Inbox.ID,
			"content":  "legacy content",
		},
	}
	_, legacyStatus, _, legacyErr := e.postEvent(legacyFlat)
	publishEvidence["spoofed_from_status"] = spoofedStatus
	publishEvidence["legacy_flat_status"] = legacyStatus
	publishEvidence["spoofed_err"] = errText(spoofedErr)
	publishEvidence["legacy_err"] = errText(legacyErr)
	switch {
	case publishErr != nil:
		r.fail(publishCheck, "the independent publish failed: "+publishErr.Error(), publishEvidence)
	case admissionDecodeErr != nil || admission["admitted"] != true || admission["id"] != event.ID:
		r.fail(publishCheck, fmt.Sprintf("an unauthenticated publish of a protected Inbox must return the admission receipt for %s, got %s",
			event.ID, tail(string(publishRaw), 200)), publishEvidence)
	case event.AppID != "inbox" || event.Type != "inbox.message":
		r.fail(publishCheck, fmt.Sprintf("the published event is app_id=%q type=%q", event.AppID, event.Type), publishEvidence)
	case event.Channel != ctx.primary.Inbox.Channel:
		r.fail(publishCheck, fmt.Sprintf("the event channel %q is not the instance channel %q", event.Channel, ctx.primary.Inbox.Channel), publishEvidence)
	case event.DedupKey != ctx.primary.Inbox.ID+":"+firstMessage:
		r.fail(publishCheck, fmt.Sprintf("the dedup key %q is not scoped to inbox+message_id", event.DedupKey), publishEvidence)
	case spoofedStatus < 400:
		r.fail(publishCheck, fmt.Sprintf("external inbox publish with spoofed system from must be rejected (HTTP 400), got %d", spoofedStatus), publishEvidence)
	case legacyStatus < 400:
		r.fail(publishCheck, fmt.Sprintf("legacy flat inbox publish must be rejected (HTTP 400), got %d", legacyStatus), publishEvidence)
	case !delivered:
		r.fail(publishCheck, "the subscribed receiver never received the independently published message: "+deliveryDetail, publishEvidence)
	case deliveredRow.Summary.Body != firstContent:
		r.fail(publishCheck, "the delivered Inbox envelope does not carry the published content", publishEvidence)
	case unread != 1:
		r.fail(publishCheck, fmt.Sprintf("the subscribed receiver must hold exactly one unread event, got %d", unread), publishEvidence)
	default:
		r.pass(publishCheck, fmt.Sprintf("an external sender published %s through the generic event route under amg.message.v1 without a session or a receiving token, spoofed from and legacy flat writes were rejected, and the subscribed receiver read the message back once with its own credential", event.ID), publishEvidence)
	}

	// ---- retained history through the canonical cursor query ---------------
	//
	// The retained read is a cursor page over the app's authorized retained
	// events: it never injects a notification, never marks anything seen and is
	// walked forward through next_cursor. There is no unpaged legacy response.
	const historyCheck = "inbox.history_cursor_pages_with_key"
	retainedIDs, firstPage := []string{}, []string{}
	// The only event this named Inbox received before the walk is the externally
	// published message, and the walk's token scope covers that resource alone, so
	// the id below is what must never leave it.
	namedInboxIDs := []string{event.ID}
	readerSeen, found, first := false, false, true
	pages, cursor, primaryCursor := 0, "", ""
	historyErr, historyDecodeErr := error(nil), error(nil)
	cliText, cliErr := "", error(nil)
	for range 6 {
		args := map[string]any{"app_id": "inbox", "scope": "retained", "limit": 2}
		if cursor != "" {
			args["cursor"] = cursor
		}
		raw, err := e.toolAuthorizedValue(ctx.reader, "amg_app", args, ctx.primary.Token)
		if err != nil {
			historyErr = err
			break
		}
		var page wireEventPage
		if err := json.Unmarshal(raw, &page); err != nil {
			historyDecodeErr = err
			break
		}
		pages++
		for _, row := range page.Events {
			retainedIDs = append(retainedIDs, row.ID)
			if first {
				firstPage = append(firstPage, row.ID)
			}
			if row.ID == event.ID {
				found, readerSeen = true, row.State.Seen
			}
		}
		first = false
		if primaryCursor == "" && page.NextCursor != "" {
			primaryCursor = page.NextCursor
		}
		cursor = page.NextCursor
		if cursor == "" {
			break
		}
	}
	// A retained read is authorized per request. The direct route without any
	// caller credential holds no scope at all and must be refused...
	noKeyStatus, noKeyBody, noKeyErr := e.getJSON("/api/v1/subscribers/"+ctx.reader+"/apps/inbox/events?scope=retained", nil)
	// ...while a registered session without the token holds no scope at all: the
	// cutover preserved no default-address rule for it and this run created no
	// pre-cutover history, so the named Inbox stays behind its own token.
	readerNoKeyStatus, readerNoKeyBody, readerNoKeyErr := e.toolAuthorized(ctx.reader, "amg_app",
		map[string]any{"app_id": "inbox", "scope": "retained", "limit": 100}, "")
	readerNoKeyPage := wireEventPage{}
	readerNoKeyDecodeErr := error(nil)
	if readerNoKeyErr == nil && readerNoKeyStatus < 300 {
		readerNoKeyDecodeErr = json.Unmarshal(readerNoKeyBody, &readerNoKeyPage)
	}
	readerNoKeyLeak := []string{}
	for _, row := range readerNoKeyPage.Events {
		if containsString(namedInboxIDs, row.ID) {
			readerNoKeyLeak = append(readerNoKeyLeak, row.ID)
		}
	}
	// A retained read is authorized per request. Another Inbox's credential reads
	// its own resource's history, so its generic query cannot disclose this
	// resource's events, and continuing this walk's own cursor under it must be an
	// explicit refusal rather than a silently different stream.
	foreignStatus, foreignBody, foreignErr = e.toolAuthorized(ctx.reader, "amg_app",
		map[string]any{"app_id": "inbox", "scope": "retained", "limit": 100}, ctx.other.Token)
	foreignPage := wireEventPage{}
	foreignDecodeErr := error(nil)
	if foreignErr == nil {
		foreignDecodeErr = json.Unmarshal(foreignBody, &foreignPage)
	}
	foreignLeak := []string{}
	for _, row := range foreignPage.Events {
		if containsString(namedInboxIDs, row.ID) {
			foreignLeak = append(foreignLeak, row.ID)
		}
	}
	foreignCursorStatus, foreignCursorBody, foreignCursorErr := 0, []byte(nil), error(nil)
	if primaryCursor != "" {
		foreignCursorStatus, foreignCursorBody, foreignCursorErr = e.toolAuthorized(ctx.reader, "amg_app",
			map[string]any{"app_id": "inbox", "scope": "retained", "cursor": primaryCursor, "limit": 2}, ctx.other.Token)
	}
	tokenPath, tokenFileErr := e.writeTokenFile("inbox-primary.token", ctx.primary.Token)
	if tokenFileErr == nil {
		cliOut, err := e.cli("tool", "amg_app", "--session", ctx.reader, "--json", `{"app_id":"inbox","scope":"retained","limit":2}`,
			"--token-file", tokenPath, "--url", e.gw.url)
		cliText, cliErr = string(cliOut), err
	}
	cliIDs := []string{}
	cliDecodeErr := error(nil)
	if cliErr == nil {
		var cliPage wireEventPage
		if err := json.Unmarshal([]byte(cliText), &cliPage); err != nil {
			cliDecodeErr = err
		} else {
			for _, row := range cliPage.Events {
				cliIDs = append(cliIDs, row.ID)
			}
		}
	}
	sort.Strings(retainedIDs)
	sort.Strings(cliIDs)
	sort.Strings(firstPage)
	historyEvidence := map[string]any{
		"pages_walked":          pages,
		"retained_ids":          retainedIDs,
		"event_id":              event.ID,
		"reader_seen":           readerSeen,
		"no_key_status":         noKeyStatus,
		"no_key_error":          errorText(noKeyBody),
		"reader_no_key_status":  readerNoKeyStatus,
		"reader_no_key_rows":    len(readerNoKeyPage.Events),
		"reader_no_key_leak":    readerNoKeyLeak,
		"named_inbox_ids":       namedInboxIDs,
		"reader_no_key_error":   errorText(readerNoKeyBody),
		"foreign_status":        foreignStatus,
		"foreign_error":         errorText(foreignBody),
		"foreign_rows":          len(foreignPage.Events),
		"foreign_leak":          foreignLeak,
		"foreign_cursor_status": foreignCursorStatus,
		"foreign_cursor_error":  errorText(foreignCursorBody),
		"walk_issued_cursor":    primaryCursor != "",
		"cli_ids":               cliIDs,
		"token_file":            filepath.Base(tokenPath),
		"probe_errors": errText(historyErr) + errText(historyDecodeErr) + errText(noKeyErr) + errText(readerNoKeyErr) +
			errText(readerNoKeyDecodeErr) + errText(foreignErr) + errText(foreignDecodeErr) + errText(foreignCursorErr) +
			errText(tokenFileErr) + errText(cliErr) + errText(cliDecodeErr),
		"token": tokenFingerprint(ctx.primary.Token),
	}
	switch {
	case historyEvidence["probe_errors"].(string) != "":
		r.fail(historyCheck, "the retained read could not be confirmed: "+historyEvidence["probe_errors"].(string), historyEvidence)
	case pages == 0 || !found:
		r.fail(historyCheck, fmt.Sprintf("the retained cursor query does not list %s: %v", event.ID, retainedIDs), historyEvidence)
	case readerSeen:
		r.fail(historyCheck, "an unsubscribed reader was reported as having seen the message", historyEvidence)
	case noKeyStatus != http.StatusUnauthorized:
		r.fail(historyCheck, fmt.Sprintf("a retained read without any caller credential must be 401, got %d %s", noKeyStatus, errorText(noKeyBody)), historyEvidence)
	case readerNoKeyErr != nil || readerNoKeyDecodeErr != nil:
		r.fail(historyCheck, "the registered no-token retained read failed: "+errText(readerNoKeyErr)+errText(readerNoKeyDecodeErr), historyEvidence)
	case readerNoKeyStatus != http.StatusUnauthorized:
		r.fail(historyCheck, fmt.Sprintf("a registered session's token-less retained read must be refused with 401, got %d %s",
			readerNoKeyStatus, errorText(readerNoKeyBody)), historyEvidence)
	case len(readerNoKeyLeak) > 0:
		r.fail(historyCheck, fmt.Sprintf("a registered session read this named Inbox's retained events without its token: %v", readerNoKeyLeak), historyEvidence)
	case foreignStatus != http.StatusOK:
		r.fail(historyCheck, fmt.Sprintf("another Inbox's credential must read its own resource's retained view (200), got %d %s",
			foreignStatus, errorText(foreignBody)), historyEvidence)
	case len(foreignLeak) > 0:
		r.fail(historyCheck, fmt.Sprintf("another Inbox's credential read this resource's retained events: %v", foreignLeak), historyEvidence)
	case primaryCursor != "" && foreignCursorStatus != http.StatusForbidden:
		r.fail(historyCheck, fmt.Sprintf("another Inbox's credential must not continue this resource's cursor (403), got %d %s",
			foreignCursorStatus, errorText(foreignCursorBody)), historyEvidence)
	case cliErr != nil || cliDecodeErr != nil:
		r.fail(historyCheck, "the CLI token-file read failed: "+errText(cliErr)+errText(cliDecodeErr), historyEvidence)
	case !reflect.DeepEqual(cliIDs, firstPage):
		r.fail(historyCheck, fmt.Sprintf("the CLI token-file read returned %v, the tool route's first page was %v", cliIDs, firstPage), historyEvidence)
	default:
		r.pass(historyCheck, fmt.Sprintf("the authenticated cursor query returned %d retained events over %d page(s) with the reader still unseen, another Inbox's credential saw none of them and could not continue the cursor, the CLI token-file path agreed, and both a caller without any credential and a registered session without the Inbox token were refused", len(retainedIDs), pages), historyEvidence)
	}

	// ---- full original body through amg_open -------------------------------
	const openCheck = "inbox.open_full_body"
	openRaw, openErr := e.toolAuthorizedValue(ctx.reader, "amg_open", map[string]any{"event_id": event.ID}, ctx.primary.Token)
	var open wireOpen
	openDecodeErr := error(nil)
	if openErr == nil {
		openDecodeErr = json.Unmarshal(openRaw, &open)
	}
	envelopeData, envelopeErr := openEnvelope(open.Content)
	var openBody, openFrom string
	if msg, ok := envelopeData["message"].(map[string]any); ok {
		openBody, _ = msg["content"].(string)
		if innerData, ok := msg["data"].(map[string]any); ok {
			openFrom, _ = innerData["from"].(string)
		}
		if openFrom == "" {
			openFrom, _ = envelopeData["from"].(string)
		}
	} else {
		openBody, _ = envelopeData["content"].(string)
		openFrom, _ = envelopeData["from"].(string)
	}
	openNoKeyStatus, openNoKeyBody, openNoKeyErr := e.toolAuthorized(ctx.reader, "amg_open", map[string]any{"event_id": event.ID}, "")
	openForeignStatus, _, openForeignErr := e.toolAuthorized(ctx.reader, "amg_open", map[string]any{"event_id": event.ID}, ctx.other.Token)
	openEvidence := map[string]any{
		"open_error":     errText(openErr) + errText(openDecodeErr),
		"envelope_error": errText(envelopeErr),
		"event_id":       open.EventID,
		"has_more":       open.HasMore,
		"total_chars":    open.TotalChars,
		"body":           openBody,
		"from":           openFrom,
		"no_key_status":  openNoKeyStatus,
		"no_key_error":   errorText(openNoKeyBody),
		"foreign_status": openForeignStatus,
		"probe_errors":   errText(openNoKeyErr) + errText(openForeignErr),
	}
	switch {
	case openErr != nil || openDecodeErr != nil:
		r.fail(openCheck, "amg_open failed with the Inbox token: "+errText(openErr)+errText(openDecodeErr), openEvidence)
	case openEvidence["probe_errors"].(string) != "":
		r.fail(openCheck, "an amg_open credential probe failed at the transport: "+openEvidence["probe_errors"].(string), openEvidence)
	case openNoKeyStatus != http.StatusUnauthorized || openForeignStatus != http.StatusForbidden:
		r.fail(openCheck, fmt.Sprintf("amg_open on an Inbox event must require that Inbox's token (no token=%d, other Inbox=%d)",
			openNoKeyStatus, openForeignStatus), openEvidence)
	case open.EventID != event.ID:
		r.fail(openCheck, fmt.Sprintf("amg_open returned event %q for %q", open.EventID, event.ID), openEvidence)
	case envelopeErr != nil:
		r.fail(openCheck, "the open content is not the event envelope JSON: "+envelopeErr.Error(), openEvidence)
	case openBody != firstContent || openFrom != "ci-worker":
		r.fail(openCheck, "the opened body is not the original message with its self-described sender", openEvidence)
	case open.HasMore:
		r.fail(openCheck, "a short body was reported as still paged", openEvidence)
	default:
		r.pass(openCheck, "amg_open returned the original message text and sender from the raw envelope, and the same Inbox token rule applies", openEvidence)
	}

	// ---- multiple receivers, and denial for those without the token ---------
	const receiversCheck = "inbox.multiple_receivers_and_token_denial"
	secondRaw, secondErr := e.toolAuthorizedValue(ctx.second, "amg_subscribe",
		inboxSubscribeArgs(ctx.primary.Inbox, false), ctx.primary.Token)
	var secondSub wireSubscription
	secondDecodeErr := error(nil)
	if secondErr == nil {
		secondDecodeErr = json.Unmarshal(secondRaw, &secondSub)
	}
	secondEvent, _, _, secondPublishErr := e.postEvent(inboxEnvelope(ctx.primary.Inbox.ID, "report-2", "smoke inbox second receiver", "ci-worker"))
	firstDelivered, firstDetail := false, "no event"
	secondDelivered, secondDetail := false, "no event"
	if secondPublishErr == nil {
		firstDelivered, _, firstDetail = r.awaitInboxEvent(e, ctx.creator, secondEvent.ID, ctx.primary.Token, 20*time.Second)
		secondDelivered, _, secondDetail = r.awaitInboxEvent(e, ctx.second, secondEvent.ID, ctx.primary.Token, 20*time.Second)
	}
	readerSubStatus, readerSubBody, readerSubErr := e.toolAuthorized(ctx.reader, "amg_subscribe",
		inboxSubscribeArgs(ctx.primary.Inbox, false), "")
	receiversEvidence := map[string]any{
		"second_error":     errText(secondErr) + errText(secondDecodeErr),
		"second":           secondSub,
		"first_delivered":  firstDelivered,
		"second_delivered": secondDelivered,
		"first_probe":      firstDetail,
		"second_probe":     secondDetail,
		"reader_status":    readerSubStatus,
		"reader_error":     errorText(readerSubBody),
		"publish_error":    errText(secondPublishErr),
		"probe_error":      errText(readerSubErr),
		"event_id":         secondEvent.ID,
	}
	switch {
	case secondErr != nil || secondDecodeErr != nil:
		r.fail(receiversCheck, "the second receiver could not subscribe with the same token: "+receiversEvidence["second_error"].(string), receiversEvidence)
	case secondSub.ID == "" || secondSub.Mode != modeInSession || secondSub.App != "inbox":
		r.fail(receiversCheck, fmt.Sprintf("the second receiver's record is id=%q mode=%q app=%q", secondSub.ID, secondSub.Mode, secondSub.App), receiversEvidence)
	case secondPublishErr != nil:
		r.fail(receiversCheck, "publishing to both receivers failed: "+secondPublishErr.Error(), receiversEvidence)
	case !firstDelivered || !secondDelivered:
		r.fail(receiversCheck, fmt.Sprintf("both receivers must get the message (first=%v second=%v)", firstDelivered, secondDelivered), receiversEvidence)
	case readerSubErr != nil:
		r.fail(receiversCheck, "the denial probe failed at the transport: "+readerSubErr.Error(), receiversEvidence)
	case readerSubStatus != http.StatusUnauthorized:
		r.fail(receiversCheck, fmt.Sprintf("a session without the token must be refused with 401, got %d %s", readerSubStatus, errorText(readerSubBody)), receiversEvidence)
	default:
		r.pass(receiversCheck, "multiple receivers subscribe with the same token and both receive, while a session without the token is refused", receiversEvidence)
	}

	// ---- the trusted-network management path reveals the token --------------
	const managementCheck = "inbox.management_credential_reveal"
	managementPath := "/api/v1/apps/inbox/resources/" + ctx.primary.Inbox.ID + "/credential"
	revealStatus, revealRaw, revealErr := e.getJSON(managementPath, nil)
	var reveal struct {
		InboxID string `json:"inbox_id"`
		ID      string `json:"id"`
		Token   string `json:"token"`
	}
	revealDecodeErr := error(nil)
	if revealErr == nil {
		revealDecodeErr = json.Unmarshal(revealRaw, &reveal)
	}
	resolvedInboxID := reveal.InboxID
	if resolvedInboxID == "" {
		resolvedInboxID = reveal.ID
	}
	managementEvidence := map[string]any{
		"status":          revealStatus,
		"error":           errText(revealErr) + errText(revealDecodeErr),
		"inbox_id":        resolvedInboxID,
		"token":           tokenFingerprint(reveal.Token),
		"matches_created": reveal.Token == ctx.primary.Token,
		"expected_token":  tokenFingerprint(ctx.primary.Token),
	}
	switch {
	case revealErr != nil || revealDecodeErr != nil:
		r.fail(managementCheck, "the credential route failed: "+errText(revealErr)+errText(revealDecodeErr), managementEvidence)
	case revealStatus != http.StatusOK || (resolvedInboxID != "" && resolvedInboxID != ctx.primary.Inbox.ID) || reveal.Token != ctx.primary.Token:
		r.fail(managementCheck, fmt.Sprintf("the credential reveal answered HTTP %d for the wrong Inbox or a different token", revealStatus), managementEvidence)
	default:
		r.pass(managementCheck, "the credential route on the trusted network reveals the receiver token, which matched the created one, with no global management key required", managementEvidence)
	}

	// ---- dedup is scoped to the Inbox --------------------------------------
	const dedupCheck = "inbox.duplicate_scoped_per_inbox"
	againEvent, _, _, againErr := e.postEvent(inboxEnvelope(ctx.primary.Inbox.ID, firstMessage, "changed body", "ci-worker"))
	otherEvent, _, _, otherInboxErr := e.postEvent(inboxEnvelope(ctx.other.Inbox.ID, firstMessage, "another inbox body", "ci-worker"))
	originalRaw, originalErr := e.toolAuthorizedValue(ctx.reader, "amg_open", map[string]any{"event_id": event.ID}, ctx.primary.Token)
	var originalOpen wireOpen
	originalDecodeErr := error(nil)
	if originalErr == nil {
		originalDecodeErr = json.Unmarshal(originalRaw, &originalOpen)
	}
	originalData, originalEnvelopeErr := openEnvelope(originalOpen.Content)
	var originalBody string
	if msg, ok := originalData["message"].(map[string]any); ok {
		originalBody, _ = msg["content"].(string)
	} else {
		originalBody, _ = originalData["content"].(string)
	}
	dedupEvidence := map[string]any{
		"redelivered_id": againEvent.ID,
		"other_inbox_id": otherEvent.ID,
		"original_id":    event.ID,
		"original_body":  originalBody,
		"expected_body":  firstContent,
		"errors":         errText(againErr) + errText(otherInboxErr) + errText(originalErr) + errText(originalDecodeErr) + errText(originalEnvelopeErr),
	}
	switch {
	case dedupEvidence["errors"].(string) != "":
		r.fail(dedupCheck, "the dedup probe failed: "+dedupEvidence["errors"].(string), dedupEvidence)
	case againEvent.ID != event.ID:
		r.fail(dedupCheck, fmt.Sprintf("the same inbox+message_id produced a second event %q instead of %q", againEvent.ID, event.ID), dedupEvidence)
	case otherEvent.ID == event.ID || otherEvent.ID == "":
		r.fail(dedupCheck, fmt.Sprintf("the same message_id in another Inbox did not produce its own event (%q)", otherEvent.ID), dedupEvidence)
	case originalBody != firstContent:
		r.fail(dedupCheck, "the retained original body changed after a duplicate delivery", dedupEvidence)
	default:
		r.pass(dedupCheck, "the same inbox+message_id is one retained event whose original body is preserved, and the same message_id in another Inbox is a different event", dedupEvidence)
	}

	// ---- an ended receiver, and a new session on the same address ----------
	const endedCheck = "inbox.ended_receiver_new_session"
	endErr := e.endSession(ctx.creator)
	creatorStatus := e.sessionStatus(ctx.creator)
	_, registerErr := e.registerSession(ctx.continuation, "Smoke Inbox continuation receiver")
	contRaw, contErr := e.toolAuthorizedValue(ctx.continuation, "amg_subscribe",
		inboxSubscribeArgs(ctx.primary.Inbox, false), ctx.primary.Token)
	var continuationSub wireSubscription
	continuationDecodeErr := error(nil)
	if contErr == nil {
		continuationDecodeErr = json.Unmarshal(contRaw, &continuationSub)
	}
	thirdEvent, _, _, thirdPublishErr := e.postEvent(inboxEnvelope(ctx.primary.Inbox.ID, "report-3", "smoke inbox continuation", "ci-worker"))
	continuationDelivered, continuationDetail := false, "no event"
	if thirdPublishErr == nil {
		continuationDelivered, _, continuationDetail = r.awaitInboxEvent(e, ctx.continuation, thirdEvent.ID, ctx.primary.Token, 20*time.Second)
	}
	creatorStatusAfter := e.sessionStatus(ctx.creator)
	endedEvidence := map[string]any{
		"end_error":            errText(endErr),
		"creator_status":       creatorStatus,
		"creator_status_after": creatorStatusAfter,
		"register_error":       errText(registerErr),
		"subscribe_error":      errText(contErr) + errText(continuationDecodeErr),
		"continuation":         continuationSub,
		"delivered":            continuationDelivered,
		"delivery_probe":       continuationDetail,
		"publish_error":        errText(thirdPublishErr),
		"event_id":             thirdEvent.ID,
	}
	switch {
	case endErr != nil || creatorStatus != "ended":
		r.fail(endedCheck, fmt.Sprintf("the receiver session did not end cleanly (status=%q error=%q)", creatorStatus, errText(endErr)), endedEvidence)
	case registerErr != nil:
		r.fail(endedCheck, "the continuation session could not be registered: "+registerErr.Error(), endedEvidence)
	case contErr != nil || continuationDecodeErr != nil:
		r.fail(endedCheck, "the same token and address were refused in a new session: "+errText(contErr)+errText(continuationDecodeErr), endedEvidence)
	case thirdPublishErr != nil:
		r.fail(endedCheck, "publishing to the continuation failed: "+thirdPublishErr.Error(), endedEvidence)
	case !continuationDelivered:
		r.fail(endedCheck, "the continuation session never received the message: "+continuationDetail, endedEvidence)
	case creatorStatusAfter != "ended":
		r.fail(endedCheck, fmt.Sprintf("the ended receiver was revived (status=%q)", creatorStatusAfter), endedEvidence)
	default:
		r.pass(endedCheck, "an ended receiver is not revived: a newly registered session subscribes to the same address with the same token and receives", endedEvidence)
	}

	// ---- the credential never reaches a log or the report -------------------
	const leakCheck = "inbox.token_never_logged"
	log := e.gw.logAll()
	reportJSON := string(mustJSON(r.buildReport(e.cfg, e)))
	leaks := []string{}
	if strings.Contains(log, ctx.primary.Token) {
		leaks = append(leaks, "gateway log")
	}
	if strings.Contains(log, ctx.other.Token) {
		leaks = append(leaks, "gateway log (secondary Inbox)")
	}
	if strings.Contains(reportJSON, ctx.primary.Token) || strings.Contains(reportJSON, ctx.other.Token) {
		leaks = append(leaks, "smoke report")
	}
	leakEvidence := map[string]any{
		"leaks":        leaks,
		"log_lines":    len(strings.Split(log, "\n")),
		"report_bytes": len(reportJSON),
		"token":        tokenFingerprint(ctx.primary.Token),
	}
	if len(leaks) > 0 {
		r.fail(leakCheck, "a receiver token appears in "+strings.Join(leaks, ", "), leakEvidence)
	} else {
		r.pass(leakCheck, "the receiver tokens appear neither in the gateway log nor anywhere in this report; evidence carries a fingerprint only", leakEvidence)
	}
}

// isRetiredInboxAddress reports whether one channel spells a retired implicit
// Inbox destination: the session.<id> and agent.<owner> addresses the cutover
// removed from publication, target resolution and subscription.
func isRetiredInboxAddress(channel string) bool {
	return strings.HasPrefix(channel, "session.") || strings.HasPrefix(channel, "agent.")
}

// checkInboxCutover proves the Inbox address cutover on the real gateway.
//
// Registration creates no Inbox rule, so no session holds an implicit receive: a
// fresh session lists no Inbox subscription and its published rules route no
// retired channel. The retired session.<id> and agent.<owner> destinations are
// refused for amg_send, for the independent event route and for subscription,
// and a bare session id or channel:<name> broadcast stays refused. The only live
// Inbox destination is a named instance: publishing to it needs no credential
// and stamps no reply_to, while subscribing to it and reading it need its
// receiver token plus the exact owner/Harness/workspace profile it is bound to.
func (r *runner) checkInboxCutover(e *env) {
	if !r.group("inbox.default_addresses") {
		return
	}
	const registrationCheck = "inbox.registration_creates_no_inbox_rule"
	const refusedCheck = "inbox.retired_destinations_refused"
	const namedCheck = "inbox.named_destination_requires_token_and_profile"

	sender, receiver := "smoke-sess-inbox-cutover-sender", "smoke-sess-inbox-cutover-receiver"
	foreign := "smoke-sess-inbox-cutover-foreign"
	senderOwner, receiverOwner, foreignOwner := "smoke-owner-inbox-cutover-sender", "smoke-owner-inbox-cutover", "smoke-owner-inbox-cutover-foreign"
	receiverAddress := "session." + receiver
	receiverAgentAddress := "agent." + receiverOwner

	for _, session := range []struct{ id, title, owner string }{
		{sender, "Smoke Inbox cutover sender", senderOwner},
		{receiver, "Smoke Inbox cutover receiver", receiverOwner},
		{foreign, "Smoke Inbox cutover foreign profile", foreignOwner},
	} {
		if _, err := e.registerOwnedSession(session.id, session.title, session.owner, "", "", false); err != nil {
			r.failPrereq(registrationCheck, "register "+session.id+": "+err.Error(),
				"a registered session supplies the profile every Inbox route authorizes", nil)
			r.unconfirmedAll("no registered session", refusedCheck, namedCheck)
			return
		}
	}

	// ---- registration creates no Inbox rule --------------------------------
	subs, subsErr := e.toolSubscriptions(receiver)
	inboxRules := []wireSubscription{}
	for _, sub := range subs {
		if sub.App == "inbox" {
			inboxRules = append(inboxRules, sub)
		}
	}
	rulesStatus, rulesBody, rulesErr := e.getJSON("/api/v1/subscribers/"+receiver+"/rules", nil)
	publishedRules := []map[string]any{}
	switch {
	case rulesErr != nil:
	case rulesStatus >= 300:
		rulesErr = fmt.Errorf("the rules route answered HTTP %d: %s", rulesStatus, errorText(rulesBody))
	default:
		var wrapper struct {
			Subscriptions []map[string]any `json:"subscriptions"`
		}
		if err := json.Unmarshal(rulesBody, &wrapper); err != nil {
			rulesErr = fmt.Errorf("decode the published rules: %w", err)
		} else {
			publishedRules = wrapper.Subscriptions
		}
	}
	retiredRules := []string{}
	for _, record := range publishedRules {
		channel, _ := record["channel"].(string)
		if isRetiredInboxAddress(channel) {
			retiredRules = append(retiredRules, channel)
		}
	}
	registrationEvidence := map[string]any{
		"receiver":               receiver,
		"receiver_address":       receiverAddress,
		"receiver_agent_address": receiverAgentAddress,
		"subscriptions":          subscriptionIDs(subs),
		"inbox_rules":            subscriptionIDs(inboxRules),
		"published_rules":        len(publishedRules),
		"retired_rules":          retiredRules,
		"subscriptions_error":    errText(subsErr),
		"rules_error":            errText(rulesErr),
	}
	switch {
	case subsErr != nil:
		r.fail(registrationCheck, "reading the fresh session's subscriptions failed: "+subsErr.Error(), registrationEvidence)
	case len(inboxRules) > 0:
		r.fail(registrationCheck, fmt.Sprintf("registration created %d Inbox rule(s) %v", len(inboxRules), subscriptionIDs(inboxRules)), registrationEvidence)
	case rulesErr != nil:
		r.fail(registrationCheck, "reading the fresh session's published rules failed: "+rulesErr.Error(), registrationEvidence)
	case len(retiredRules) > 0:
		r.fail(registrationCheck, "a published rule still routes a retired Inbox address: "+strings.Join(retiredRules, ", "), registrationEvidence)
	default:
		r.pass(registrationCheck, fmt.Sprintf("registering %s created no Inbox rule and no published rule routes session.<id>/agent.<owner>; the session starts with %d subscription(s)",
			receiver, len(subs)), registrationEvidence)
	}

	// ---- the named Inbox both remaining probes use -------------------------
	inbox, inboxErr := r.createNamedInbox(e, receiver, "Smoke Inbox cutover named destination")
	if inboxErr != nil {
		r.failPrereq(namedCheck, "amg_inbox_create failed: "+inboxErr.Error(),
			"a registered session with a complete owner/Harness/workspace profile creates a named Inbox", nil)
		r.unconfirmed(refusedCheck, "no named Inbox was created")
		return
	}

	// ---- the retired destinations are refused ------------------------------
	publishProbes := []struct{ label, target string }{
		{"session address", receiverAddress},
		{"agent address", receiverAgentAddress},
		{"bare session id", receiver},
		{"channel broadcast", "channel:smoke.team"},
	}
	publishRefusals := map[string]any{}
	unrefusedPublish := []string{}
	for _, probe := range publishProbes {
		status, body, err := e.toolAuthorized(sender, "amg_send", map[string]any{
			"format":  "amg.message.v1",
			"target":  probe.target,
			"content": "retired destination probe",
		}, "")
		publishRefusals[probe.label] = fmt.Sprintf("HTTP %d %s", status, errorText(body))
		switch {
		case err != nil:
			unrefusedPublish = append(unrefusedPublish, probe.label+" (transport: "+err.Error()+")")
		case status < 400:
			unrefusedPublish = append(unrefusedPublish, probe.label+" (HTTP "+strconv.Itoa(status)+")")
		}
	}
	// The independent event route is the other way in: an external sender naming a
	// retired address in data.inbox_id must be refused there too.
	_, retiredPublishStatus, retiredPublishBody, retiredPublishErr := e.postEvent(
		inboxEnvelope(receiverAddress, "retired-1", "retired destination probe", "ci-worker"))
	// A subscription cannot name a retired address either. Both probes present the
	// Inbox's valid token, so the refusal is the retired address and not a missing
	// credential; the token-less probe keeps the credential requirement visible.
	channelStatus, channelBody, channelErr := e.toolAuthorized(receiver, "amg_subscribe",
		map[string]any{subscribeAppArg: "inbox", subscribeChannelArg: receiverAddress}, inbox.Token)
	filterStatus, filterBody, filterErr := e.toolAuthorized(receiver, "amg_subscribe",
		map[string]any{subscribeAppArg: "inbox", subscribeFiltersArg: []any{eqCondition("data.inbox_id", receiverAgentAddress)}}, inbox.Token)
	noTokenStatus, noTokenBody, noTokenErr := e.toolAuthorized(receiver, "amg_subscribe",
		map[string]any{subscribeAppArg: "inbox", subscribeChannelArg: receiverAddress}, "")
	retained, retainedErr := e.retainNamedInbox(receiver, inbox, 100)
	retiredEvidence := map[string]any{
		"inbox":              inbox.evidence(),
		"sender":             sender,
		"publish_refusals":   publishRefusals,
		"unrefused_publish":  unrefusedPublish,
		"fixed_route_status": retiredPublishStatus,
		"fixed_route_error":  errorText(retiredPublishBody),
		"channel_status":     channelStatus,
		"channel_error":      errorText(channelBody),
		"filter_status":      filterStatus,
		"filter_error":       errorText(filterBody),
		"no_token_status":    noTokenStatus,
		"no_token_error":     errorText(noTokenBody),
		"retained_rows":      len(retained.Events),
		"retained_ids":       pageIDs(retained),
		"retained_error":     errText(retainedErr),
		"probe_errors":       errText(channelErr) + errText(filterErr) + errText(noTokenErr),
	}
	switch {
	case len(unrefusedPublish) > 0:
		r.fail(refusedCheck, "amg_send accepted a retired destination: "+strings.Join(unrefusedPublish, ", "), retiredEvidence)
	case retiredPublishErr == nil || retiredPublishStatus < 400:
		r.fail(refusedCheck, fmt.Sprintf("the independent event route accepted a retired address (HTTP %d): %s",
			retiredPublishStatus, errorText(retiredPublishBody)), retiredEvidence)
	case retiredEvidence["probe_errors"].(string) != "":
		r.fail(refusedCheck, "a retirement probe failed at the transport: "+retiredEvidence["probe_errors"].(string), retiredEvidence)
	case channelStatus < 400 || !strings.Contains(errorText(channelBody), receiverAddress):
		r.fail(refusedCheck, fmt.Sprintf("amg_subscribe with a valid token must refuse the retired channel %s by name (HTTP %d): %s",
			receiverAddress, channelStatus, errorText(channelBody)), retiredEvidence)
	case filterStatus < 400 || !strings.Contains(errorText(filterBody), receiverAgentAddress):
		r.fail(refusedCheck, fmt.Sprintf("amg_subscribe with a valid token must refuse the retired filter %s by name (HTTP %d): %s",
			receiverAgentAddress, filterStatus, errorText(filterBody)), retiredEvidence)
	case noTokenStatus != http.StatusUnauthorized:
		r.fail(refusedCheck, fmt.Sprintf("a token-less Inbox subscription must be refused with 401, got %d %s", noTokenStatus, errorText(noTokenBody)), retiredEvidence)
	case retainedErr != nil || len(retained.Events) != 0:
		r.fail(refusedCheck, fmt.Sprintf("the refused publications left %d event(s) in the named Inbox %v", len(retained.Events), errText(retainedErr)), retiredEvidence)
	default:
		r.pass(refusedCheck, fmt.Sprintf("%s, %s, a bare session id and channel:<name> are all refused for amg_send, the independent event route refuses a retired address, and a valid Inbox token cannot subscribe to either retired spelling while a token-less subscription stays 401 with nothing admitted",
			receiverAddress, receiverAgentAddress), retiredEvidence)
	}

	// ---- the named destination: one-way publish, token + profile to read ----
	//
	// The 64-bit integer travels inside data, so every hop has to keep it exact:
	// a float64 decode anywhere would answer 9007199254740992 instead.
	const bigOrder = int64(9007199254740993)
	sub, subErr := e.subscribeNamedInbox(receiver, inbox, false)
	bigOrderText := strconv.FormatInt(bigOrder, 10)
	sendRaw, sendErr := e.toolAuthorizedValue(sender, "amg_send", map[string]any{
		"format":  "amg.message.v1",
		"target":  inbox.Channel,
		"title":   "Smoke named Inbox ping",
		"content": "ping through the named destination",
		"data":    map[string]any{"order_id": bigOrder},
	}, "")
	var admission struct {
		ID      string `json:"id"`
		AppID   string `json:"app_id"`
		Channel string `json:"channel"`
		ReplyTo string `json:"reply_to"`
	}
	sendDecodeErr := error(nil)
	if sendErr == nil {
		sendDecodeErr = json.Unmarshal(sendRaw, &admission)
	}
	delivered, deliverDetail := false, "no read"
	if admission.ID != "" {
		delivered, deliverDetail = pollUntil(time.Now().Add(20*time.Second), 200*time.Millisecond, func() (bool, string) {
			page, err := e.receiveNamedInbox(receiver, inbox, 50)
			if err != nil {
				return false, "read the named Inbox: " + err.Error()
			}
			row, ok := findEvent(page, admission.ID)
			if !ok {
				return false, "the named Inbox does not list the message yet"
			}
			return true, fmt.Sprintf("listed with seen=%v notify=%v", row.State.Seen, row.State.Notify)
		})
	}
	// A registered profile without the token reads nothing, and the same token
	// under another profile reads nothing either.
	readNoTokenStatus, readNoTokenBody, readNoTokenErr := e.toolAuthorized(receiver, "amg_app",
		map[string]any{"app_id": "inbox", "scope": "retained", "limit": 100}, "")
	openNoTokenStatus, openNoTokenBody, openNoTokenErr := e.toolAuthorized(receiver, "amg_open",
		map[string]any{"event_id": admission.ID}, "")
	foreignSubStatus, foreignSubBody, foreignSubErr := e.toolAuthorized(foreign, "amg_subscribe",
		map[string]any{subscribeAppArg: "inbox", subscribeChannelArg: inbox.Channel}, inbox.Token)
	foreignOpenStatus, foreignOpenBody, foreignOpenErr := e.toolAuthorized(foreign, "amg_open",
		map[string]any{"event_id": admission.ID}, inbox.Token)
	var opened wireOpen
	openErr := error(nil)
	if admission.ID != "" {
		openRaw, err := e.toolAuthorizedValue(receiver, "amg_open", map[string]any{"event_id": admission.ID}, inbox.Token)
		if err != nil {
			openErr = err
		} else if err := json.Unmarshal(openRaw, &opened); err != nil {
			openErr = err
		}
	}
	// The channel, reply address and payload are what the receiver sees; the
	// 64-bit integer is decoded with UseNumber so its lexical form survives.
	var openData map[string]any
	openDecodeErr := error(nil)
	if openErr == nil {
		decoder := json.NewDecoder(strings.NewReader(opened.Content))
		decoder.UseNumber()
		openDecodeErr = decoder.Decode(&openData)
	}
	openReplyTo, _ := openData["reply_to"].(string)
	openChannel, _ := openData["channel"].(string)
	openInboxID, openOrder := "", ""
	if envelope, ok := openData["data"].(map[string]any); ok {
		openInboxID, _ = envelope["inbox_id"].(string)
		if message, ok := envelope["message"].(map[string]any); ok {
			if inner, ok := message["data"].(map[string]any); ok {
				if number, ok := inner["order_id"].(json.Number); ok {
					openOrder = number.String()
				}
			}
		}
	}
	namedEvidence := map[string]any{
		"inbox":                    inbox.evidence(),
		"sender":                   sender,
		"receiver":                 receiver,
		"foreign":                  foreign,
		"send_error":               errText(sendErr) + errText(sendDecodeErr),
		"admission":                admission,
		"subscription_error":       errText(subErr),
		"subscription":             sub,
		"delivered":                delivered,
		"delivery_probe":           deliverDetail,
		"read_no_token_status":     readNoTokenStatus,
		"read_no_token_error":      errorText(readNoTokenBody),
		"open_no_token_status":     openNoTokenStatus,
		"open_no_token_error":      errorText(openNoTokenBody),
		"foreign_subscribe_status": foreignSubStatus,
		"foreign_subscribe_error":  errorText(foreignSubBody),
		"foreign_open_status":      foreignOpenStatus,
		"foreign_open_error":       errorText(foreignOpenBody),
		"open_error":               errText(openErr) + errText(openDecodeErr),
		"opened_event":             opened.EventID,
		"open_channel":             openChannel,
		"open_inbox_id":            openInboxID,
		"open_reply_to":            openReplyTo,
		"open_order_id":            openOrder,
		"expected_order_id":        bigOrderText,
		"probe_errors": errText(readNoTokenErr) + errText(openNoTokenErr) +
			errText(foreignSubErr) + errText(foreignOpenErr),
	}
	switch {
	case sendErr != nil || sendDecodeErr != nil || admission.ID == "":
		r.fail(namedCheck, "publishing to the named Inbox without a credential failed: "+namedEvidence["send_error"].(string), namedEvidence)
	case admission.AppID != "inbox" || admission.Channel != inbox.Channel:
		r.fail(namedCheck, fmt.Sprintf("the admission is app=%q channel=%q, not the named Inbox %s",
			admission.AppID, admission.Channel, inbox.Channel), namedEvidence)
	case admission.ReplyTo != "":
		r.fail(namedCheck, fmt.Sprintf("a named Inbox delivery is one-way and must stamp no reply_to, got %q", admission.ReplyTo), namedEvidence)
	case subErr != nil:
		r.fail(namedCheck, "the token-bearing subscription to the named Inbox failed: "+subErr.Error(), namedEvidence)
	case sub.App != "inbox" || sub.Mode != modeInSession || sub.Channel != inbox.Channel:
		r.fail(namedCheck, fmt.Sprintf("the granted record is app=%q mode=%q channel=%q, not the named Inbox %s",
			sub.App, sub.Mode, sub.Channel, inbox.Channel), namedEvidence)
	case !delivered:
		r.fail(namedCheck, "the subscribed receiver never listed the message: "+deliverDetail, namedEvidence)
	case readNoTokenStatus != http.StatusUnauthorized:
		r.fail(namedCheck, fmt.Sprintf("a named Inbox read without its token must be 401, got %d %s", readNoTokenStatus, errorText(readNoTokenBody)), namedEvidence)
	case openNoTokenStatus != http.StatusUnauthorized:
		r.fail(namedCheck, fmt.Sprintf("amg_open on a named Inbox event without its token must be 401, got %d %s", openNoTokenStatus, errorText(openNoTokenBody)), namedEvidence)
	case foreignSubStatus != http.StatusForbidden:
		r.fail(namedCheck, fmt.Sprintf("the same token under another owner/Harness/workspace profile must be refused when subscribing, got %d",
			foreignSubStatus), namedEvidence)
	case foreignOpenStatus < http.StatusBadRequest:
		// A detail read answers a caller that cannot see the Event with a refusal
		// that does not disclose it (the same answer as an unknown event id), so
		// any 4xx is a refusal here; only content would be a leak.
		r.fail(namedCheck, fmt.Sprintf("the same token under another profile must not open the Event, got %d %s",
			foreignOpenStatus, errorText(foreignOpenBody)), namedEvidence)
	case namedEvidence["probe_errors"].(string) != "":
		r.fail(namedCheck, "a token/profile probe failed at the transport: "+namedEvidence["probe_errors"].(string), namedEvidence)
	case openErr != nil || openDecodeErr != nil:
		r.fail(namedCheck, "amg_open with the Inbox token failed: "+namedEvidence["open_error"].(string), namedEvidence)
	case opened.EventID != admission.ID:
		r.fail(namedCheck, fmt.Sprintf("amg_open returned event %q for %q", opened.EventID, admission.ID), namedEvidence)
	case openChannel != inbox.Channel || openInboxID != inbox.ID:
		r.fail(namedCheck, fmt.Sprintf("the opened envelope is channel=%q inbox_id=%q, not the named Inbox", openChannel, openInboxID), namedEvidence)
	case openReplyTo != "":
		r.fail(namedCheck, fmt.Sprintf("the opened envelope carries reply_to=%q, a named Inbox delivery has no reply address", openReplyTo), namedEvidence)
	case openOrder != bigOrderText:
		r.fail(namedCheck, fmt.Sprintf("the opened 64-bit integer is %q, not %q", openOrder, bigOrderText), namedEvidence)
	default:
		r.pass(namedCheck, fmt.Sprintf("the named Inbox %s accepted a credential-free one-way publish with no reply_to and exact 64-bit data, the same token plus the bound profile subscribed and read it, and a missing token or another profile was refused",
			inbox.Channel), namedEvidence)
	}
}

// opHeader spells the transport operation identity one tool call carries.
func opHeader(op string) map[string]string {
	if op == "" {
		return nil
	}
	return map[string]string{"Idempotency-Key": op}
}
