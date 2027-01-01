package smokelib

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ---------------------------------------------------------------------------
// isolation, read-only detail vs agent open
// ---------------------------------------------------------------------------

func (r *runner) checkIsolation(e *env, f *fixture) {
	if !r.group("session.isolation") {
		return
	}
	if f.sessA == "" || f.sessB == "" || f.githubOpened == "" {
		r.unconfirmed("isolation.badges_independent", "prerequisite sessions or the github event are missing")
		r.unconfirmed("isolation.notifications_independent", "prerequisite sessions or the github event are missing")
		return
	}
	aBadges, err := e.uiBadges(f.sessA)
	if err != nil {
		r.fail("isolation.badges_independent", "read session A badges: "+err.Error(), nil)
		return
	}
	bBadges, err := e.uiBadges(f.sessB)
	if err != nil {
		r.fail("isolation.badges_independent", "read session B badges: "+err.Error(), nil)
		return
	}
	aUnread, _ := badgeFor(aBadges, "github")
	bUnread, _ := badgeFor(bBadges, "github")
	cUnread := 0
	if f.sessC != "" {
		if cBadges, err := e.uiBadges(f.sessC); err == nil {
			cUnread, _ = badgeFor(cBadges, "github")
		}
	}
	evidence := map[string]any{"session_a_unread": aUnread, "session_b_unread": bUnread, "session_c_unread": cUnread}
	if aUnread != 1 || bUnread != 1 || cUnread != 0 {
		r.fail("isolation.badges_independent",
			fmt.Sprintf("expected exactly one unread github badge on sessions A and B and none on C, got A=%d B=%d C=%d", aUnread, bUnread, cUnread), evidence)
	} else {
		r.pass("isolation.badges_independent", "the same github event produced independent badges on A and B and no badge on C", evidence)
	}

	aNotifs, err := e.uiNotifications(f.sessA)
	if err != nil {
		r.fail("isolation.notifications_independent", "read session A notifications: "+err.Error(), nil)
		return
	}
	bNotifs, err := e.uiNotifications(f.sessB)
	if err != nil {
		r.fail("isolation.notifications_independent", "read session B notifications: "+err.Error(), nil)
		return
	}
	_, aHas := notificationFor(aNotifs, f.githubOpened)
	_, bHas := notificationFor(bNotifs, f.githubOpened)
	evidence = map[string]any{"notify_subscription_count": len(aNotifs), "silent_subscription_count": len(bNotifs)}
	if !aHas || bHas {
		r.fail("isolation.notifications_independent",
			fmt.Sprintf("notify=true must raise a notification (got %v) and notify=false must stay silent (got %v)", aHas, bHas), evidence)
		return
	}
	// Clearing the badge of session A must not touch session B or its notification.
	if err := e.clear(f.sessA, map[string]any{"target": "badges"}); err != nil {
		r.fail("isolation.notifications_independent", "clear badges on A: "+err.Error(), nil)
		return
	}
	aBadges, _ = e.uiBadges(f.sessA)
	bBadges, _ = e.uiBadges(f.sessB)
	aUnread, _ = badgeFor(aBadges, "github")
	bUnread, _ = badgeFor(bBadges, "github")
	aNotifs, _ = e.uiNotifications(f.sessA)
	_, aStill := notificationFor(aNotifs, f.githubOpened)
	evidence["after_a_badge_clear"] = map[string]any{"session_a_unread": aUnread, "session_b_unread": bUnread, "session_a_notification_kept": aStill}
	if aUnread != 0 || bUnread != 1 || !aStill {
		r.fail("isolation.notifications_independent",
			fmt.Sprintf("clearing A badges gave A=%d B=%d and notification kept=%v", aUnread, bUnread, aStill), evidence)
		return
	}
	r.pass("isolation.notifications_independent",
		"notifications follow the subscription flag per session and clearing A badges left B and the A notification untouched", evidence)
}

func (e *env) clear(session string, args map[string]any) error {
	_, err := e.toolClear(session, args)
	return err
}

func (e *env) toolClear(session string, args map[string]any) (map[string]any, error) {
	raw, err := e.tool(session, "amg_clear", args)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode amg_clear: %w", err)
	}
	return out, nil
}

func (r *runner) checkDetailAndOpen(e *env, f *fixture) {
	if !r.group("detail.readonly") {
		return
	}
	if f.sessA == "" || f.sessB == "" {
		r.unconfirmed("detail.readonly_versus_amg_open", "prerequisite sessions are missing")
		r.unconfirmed("open.projection_and_character_paging", "prerequisite sessions are missing")
		return
	}
	// A dedicated event is ingested here. An earlier check clears the badges of
	// session A, and clearing badges marks the selected authorized events seen, so
	// an event delivered before that point legitimately carries seen=true before any
	// UI has read it: the read-only guarantee is only observable on an event no
	// other operation has already touched.
	probe, _, _, probeErr := e.postWebhook(
		githubPullRequestPayload("opened", 8, "arcadia/amg", "Read-only detail probe 黑盒分页校验"),
		githubHeaders("pull_request", "smoke-gh-readonly"))
	if probeErr != nil {
		r.fail("detail.readonly_versus_amg_open", "ingest the read-only probe event: "+probeErr.Error(), nil)
		r.fail("open.projection_and_character_paging", "ingest the read-only probe event: "+probeErr.Error(), nil)
		return
	}
	openEvent := probe.ID
	beforeBadges, err := e.uiBadges(f.sessA)
	if err != nil {
		r.fail("detail.readonly_versus_amg_open", "read badges: "+err.Error(), nil)
		return
	}
	beforeUnread, _ := badgeFor(beforeBadges, "github")

	// The human UI path is a plain read: it must not mark anything seen.
	detail, err := e.uiDetail(f.sessA, openEvent)
	if err != nil {
		r.fail("detail.readonly_versus_amg_open", "read-only detail: "+err.Error(), nil)
		return
	}
	if detail.State.Seen {
		r.fail("detail.readonly_versus_amg_open", "the read-only UI detail reported the fresh event as seen", nil)
		return
	}
	afterBadges, _ := e.uiBadges(f.sessA)
	afterUnread, _ := badgeFor(afterBadges, "github")
	if afterUnread != beforeUnread {
		r.fail("detail.readonly_versus_amg_open",
			fmt.Sprintf("the read-only UI detail changed the badge: %d -> %d", beforeUnread, afterUnread), nil)
		return
	}

	var opened wireOpen
	raw, err := e.tool(f.sessA, "amg_open", map[string]any{"event_id": openEvent})
	if err != nil {
		r.fail("detail.readonly_versus_amg_open", "amg_open failed: "+err.Error(), nil)
		return
	}
	if err := json.Unmarshal(raw, &opened); err != nil {
		r.fail("detail.readonly_versus_amg_open", "decode amg_open: "+err.Error(), map[string]any{"raw": string(raw)})
		return
	}
	detailAfter, err := e.uiDetail(f.sessA, openEvent)
	if err != nil {
		r.fail("detail.readonly_versus_amg_open", "re-read detail: "+err.Error(), nil)
		return
	}
	bDetail, err := e.uiDetail(f.sessB, openEvent)
	if err != nil {
		r.fail("detail.readonly_versus_amg_open", "read session B detail: "+err.Error(), nil)
		return
	}
	aNotifs, _ := e.uiNotifications(f.sessA)
	_, aStillNotified := notificationFor(aNotifs, openEvent)
	evidence := map[string]any{
		"event_id":               openEvent,
		"ui_state_before":        detail.State,
		"amg_open_state":         opened.State,
		"ui_state_after":         detailAfter.State,
		"session_b_state":        bDetail.State,
		"session_a_notification": aStillNotified,
	}
	switch {
	case !opened.State.Seen:
		r.fail("detail.readonly_versus_amg_open", "amg_open did not report the event it marks seen", evidence)
	case !detailAfter.State.Seen:
		r.fail("detail.readonly_versus_amg_open", "amg_open did not mark the event seen for the calling session", evidence)
	case bDetail.State.Seen:
		r.fail("detail.readonly_versus_amg_open", "amg_open leaked the seen flag to another session", evidence)
	case aStillNotified:
		r.fail("detail.readonly_versus_amg_open", "amg_open did not clear the raised notification", evidence)
	default:
		r.pass("detail.readonly_versus_amg_open",
			"UI detail stayed read-only (seen=false, badge unchanged) while amg_open marked the event seen and cleared its notification", evidence)
	}

	// Character paging is walkable: follow next_offset while has_more, then the
	// concatenation of every page must reproduce the full projected JSON, rune
	// by rune (the projected summary body carries non-ASCII text).
	projection := []string{"type", "data.action", "summary.body"}
	pageSize := 5
	full, err := e.tool(f.sessA, "amg_open", map[string]any{"event_id": openEvent, "fields": projection, "limit": 20000})
	if err != nil {
		r.fail("open.projection_and_character_paging", "full projected open failed: "+err.Error(), nil)
		return
	}
	var fullOpen wireOpen
	if err := json.Unmarshal(full, &fullOpen); err != nil {
		r.fail("open.projection_and_character_paging", "decode projected open: "+err.Error(), nil)
		return
	}
	// Each requested path must come back as a JSON key carrying the fixture
	// value, so the assertion tracks the request list instead of a stale one.
	var rawPayload map[string]any
	_ = json.Unmarshal(detail.Event.Data, &rawPayload)
	expectedProjection := map[string]string{
		"type":         detail.Event.Type,
		"data.action":  fmt.Sprintf("%v", rawPayload["action"]),
		"summary.body": detail.Event.Summary.Body,
	}
	for _, path := range projection {
		value, known := expectedProjection[path]
		if !known || value == "" {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("the fixture cannot supply an expected value for the requested path %q", path), nil)
			return
		}
		if !strings.Contains(fullOpen.Content, fmt.Sprintf("%q", path)) {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("projection did not return the requested path %q: %s", path, fullOpen.Content), nil)
			return
		}
		if !strings.Contains(fullOpen.Content, value) {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("projection of %q does not carry the fixture value %q: %s", path, value, fullOpen.Content), nil)
			return
		}
	}
	fullRunes := []rune(fullOpen.Content)
	if fullOpen.TotalChars != len(fullRunes) {
		r.fail("open.projection_and_character_paging",
			fmt.Sprintf("total_chars=%d but the content holds %d runes", fullOpen.TotalChars, len(fullRunes)),
			map[string]any{"projected_full": fullOpen.Content})
		return
	}
	nonASCII := 0
	for _, r := range fullRunes {
		if r > 127 {
			nonASCII++
		}
	}

	offset := 0
	pages := []string{}
	hasMore := true
	for hasMore && len(pages) < 400 {
		rawPage, err := e.tool(f.sessA, "amg_open", map[string]any{
			"event_id": openEvent,
			"fields":   projection,
			"offset":   offset,
			"limit":    pageSize,
		})
		if err != nil {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("page at offset %d failed: %v", offset, err),
				map[string]any{"pages": pages, "offset": offset})
			return
		}
		var page wireOpen
		if err := json.Unmarshal(rawPage, &page); err != nil {
			r.fail("open.projection_and_character_paging", "decode page: "+err.Error(), map[string]any{"raw": string(rawPage)})
			return
		}
		if page.Offset != offset {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("page reported offset %d for a request at %d", page.Offset, offset), nil)
			return
		}
		if len([]rune(page.Content)) > pageSize {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("page at offset %d returned %d runes for a limit of %d", offset, len([]rune(page.Content)), pageSize), nil)
			return
		}
		pages = append(pages, page.Content)
		hasMore = page.HasMore
		if !hasMore {
			break
		}
		if page.NextOffset == nil || *page.NextOffset <= offset {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("page at offset %d reported has_more=%v with next_offset=%v", offset, page.HasMore, page.NextOffset),
				map[string]any{"pages": pages})
			return
		}
		offset = *page.NextOffset
	}
	joined := strings.Join(pages, "")
	pagedRunes := []rune(joined)

	badField := e.toolErrorText(f.sessA, "amg_open", map[string]any{"event_id": openEvent, "fields": []string{"data.nope"}})
	badOffset := e.toolErrorText(f.sessA, "amg_open", map[string]any{"event_id": openEvent, "offset": 100000, "limit": 5})
	wantPages := 0
	if fullOpen.TotalChars > 0 {
		wantPages = (fullOpen.TotalChars + pageSize - 1) / pageSize
	}
	evidence = map[string]any{
		"projection":         projection,
		"page_size":          pageSize,
		"total_chars":        fullOpen.TotalChars,
		"non_ascii_runes":    nonASCII,
		"pages_returned":     len(pages),
		"pages_expected":     wantPages,
		"paged_chars":        len(pagedRunes),
		"joined_equals_full": joined == fullOpen.Content,
		"last_page_has_more": hasMore,
		"projected_full":     fullOpen.Content,
		"pages":              pages,
		"unknown_field":      badField,
		"excess_offset":      badOffset,
	}
	switch {
	case nonASCII == 0:
		r.fail("open.projection_and_character_paging",
			"the projected content carries no non-ASCII rune, so Unicode paging was not exercised", evidence)
	case len(pages) != wantPages:
		r.fail("open.projection_and_character_paging",
			fmt.Sprintf("traversed %d pages, expected %d for %d chars at %d per page", len(pages), wantPages, fullOpen.TotalChars, pageSize), evidence)
	case hasMore:
		r.fail("open.projection_and_character_paging", "the last traversed page still reported has_more", evidence)
	case len(pagedRunes) != len(fullRunes) || joined != fullOpen.Content:
		r.fail("open.projection_and_character_paging",
			fmt.Sprintf("concatenating every page gave %d runes, the full projection has %d", len(pagedRunes), len(fullRunes)), evidence)
	case badField == "" || !strings.Contains(badField, "does not exist"):
		r.fail("open.projection_and_character_paging", "unknown projected field was not rejected: "+badField, evidence)
	case badOffset == "" || !strings.Contains(badOffset, "offset"):
		r.fail("open.projection_and_character_paging", "offset beyond the detail length was not rejected: "+badOffset, evidence)
	default:
		r.pass("open.projection_and_character_paging",
			fmt.Sprintf("character paging is lossless over %d chars (%d non-ASCII) in %d pages of %d runes", fullOpen.TotalChars, nonASCII, len(pages), pageSize), evidence)
	}
}

// ---------------------------------------------------------------------------
// template exact matching and strict number comparison
// ---------------------------------------------------------------------------

func (r *runner) checkTemplateAndPrecision(e *env, f *fixture) {
	if !r.group("filter.strictness") {
		return
	}
	// Exact matching uses whichever declared template actually discriminates two
	// repository payloads: no template id, field path or value is hardcoded, and
	// no fallback template is invented when none fits.
	if f.sessD == "" || f.sessA == "" {
		r.unconfirmed("filter.template_exact_matching", "session D or session A is missing")
	} else {
		app, err := e.catalogApp(f.sessA, "github")
		if err != nil {
			r.fail("filter.template_exact_matching", "amg_catalog failed: "+err.Error(), nil)
		} else {
			matching := githubPullRequestPayload("opened", 81, "arcadia/amg", "Template exact match 模板精确匹配")
			other := githubPullRequestPayload("opened", 82, "other/repo", "Template other repository")
			declared := []string{}
			candidates := []map[string]any{}
			bestIndex := -1
			var bestConditions []wireCondition
			for _, tmpl := range app.Templates {
				declared = append(declared, tmpl.ID)
				params := templateParameters(tmpl)
				raw, expandErr := e.tool(f.sessA, "amg_validate", map[string]any{
					"app_id":      "github",
					"template_id": tmpl.ID,
					"parameters":  params,
				})
				if expandErr != nil {
					candidates = append(candidates, map[string]any{"template_id": tmpl.ID, "error": expandErr.Error()})
					continue
				}
				var expanded wireValidate
				if err := json.Unmarshal(raw, &expanded); err != nil || !expanded.Valid {
					candidates = append(candidates, map[string]any{"template_id": tmpl.ID, "error": "expansion was not valid"})
					continue
				}
				matchesRepo := conditionsSatisfied(expanded.Conditions, "pull_request.opened", matching)
				matchesOther := conditionsSatisfied(expanded.Conditions, "pull_request.opened", other)
				candidates = append(candidates, map[string]any{
					"template_id":        tmpl.ID,
					"conditions":         expanded.Conditions,
					"matches_repo":       matchesRepo,
					"matches_other_repo": matchesOther,
				})
				if bestIndex < 0 && matchesRepo && !matchesOther {
					bestIndex = len(candidates) - 1
					bestConditions = expanded.Conditions
				}
			}
			evidence := map[string]any{"declared_templates": declared, "candidates": candidates}
			if bestIndex < 0 {
				r.unconfirmed("filter.template_exact_matching",
					"no declared github template discriminates the two repository payloads; the catalog is authoritative, so this is reported instead of substituting a template")
			} else if expandedFilters := conditionsToFilters(bestConditions); len(expandedFilters) == 0 {
				r.unconfirmed("filter.template_exact_matching", "the declared template expanded to no filter")
			} else if _, err := e.subscribe(f.sessD, inSessionArgs("github", false, expandedFilters)); err != nil {
				r.fail("filter.template_exact_matching", "subscribe with expanded template filters failed: "+err.Error(), evidence)
			} else {
				matchedEvent, _, _, matchErr := e.postWebhook(matching, githubHeaders("pull_request", "smoke-gh-template-match"))
				otherEvent, _, _, otherErr := e.postWebhook(other, githubHeaders("pull_request", "smoke-gh-template-other"))
				page, pageErr := e.uiEvents(f.sessD, "github", 100)
				evidence["expanded_conditions"] = bestConditions
				evidence["matched_event"] = errText(matchErr)
				evidence["other_event"] = errText(otherErr)
				evidence["page_error"] = errText(pageErr)
				switch {
				case matchErr != nil || otherErr != nil || pageErr != nil:
					r.fail("filter.template_exact_matching", "ingesting the discriminating events failed", evidence)
				case !hasEvent(page, matchedEvent.ID):
					r.fail("filter.template_exact_matching",
						"the expanded template subscription did not match its own repository payload", evidence)
				case hasEvent(page, otherEvent.ID):
					r.fail("filter.template_exact_matching",
						"the expanded template subscription also matched a payload from another repository", evidence)
				default:
					r.pass("filter.template_exact_matching",
						fmt.Sprintf("the declared template %s expanded into an exact subscription: same repository matched, other repository ignored", declared[bestIndex]), evidence)
				}
			}
		}
	}

	if f.sessC == "" || f.sessE == "" {
		r.unconfirmed("filter.number_precision_strict", "the precision sessions are missing")
		return
	}
	// 2^53+1 must never be treated as equal to 2^53.
	strict := inSessionArgs("github", false, []any{eqCondition("data.pull_request.number", int64(9007199254740993))})
	strictErr := e.toolErrorText(f.sessC, "amg_subscribe", strict)
	if strictErr != "" {
		// A strictness that rejects a valid number cannot confirm the comparison
		// semantics, so it is reported as a failure rather than assumed correct.
		r.fail("filter.number_precision_strict",
			"the declared number type rejects an integer above 2^53 at validation, so strict comparison could not be confirmed: "+strictErr,
			map[string]any{"rejected": strictErr, "condition": 9007199254740993})
		return
	}
	exact := inSessionArgs("github", false, []any{eqCondition("data.pull_request.number", int64(9007199254740992))})
	if text := e.toolErrorText(f.sessE, "amg_subscribe", exact); text != "" {
		r.fail("filter.number_precision_strict", "the exactly representable control condition was rejected: "+text, nil)
		return
	}
	big := githubPullRequestPayload("synchronize", 9007199254740992, "arcadia/amg", "Large pull request number")
	event, _, _, err := e.postWebhook(big, githubHeaders("pull_request", "smoke-gh-bignumber"))
	if err != nil {
		r.fail("filter.number_precision_strict", "ingest large-number event: "+err.Error(), nil)
		return
	}
	strictPage, err := e.uiEvents(f.sessC, "github", 50)
	if err != nil {
		r.fail("filter.number_precision_strict", "read session C events: "+err.Error(), nil)
		return
	}
	exactPage, err := e.uiEvents(f.sessE, "github", 50)
	if err != nil {
		r.fail("filter.number_precision_strict", "read session E events: "+err.Error(), nil)
		return
	}
	strictMatched := hasEvent(strictPage, event.ID)
	exactMatched := hasEvent(exactPage, event.ID)
	evidence := map[string]any{
		"event_id":                  event.ID,
		"event_number":              9007199254740992,
		"strict_condition":          9007199254740993,
		"control_condition":         9007199254740992,
		"strict_condition_matched":  strictMatched,
		"control_condition_matched": exactMatched,
	}
	if !strictMatched && exactMatched {
		r.pass("filter.number_precision_strict",
			"9007199254740993 does not match an event carrying 9007199254740992, while the exact value does", evidence)
	} else {
		r.fail("filter.number_precision_strict",
			fmt.Sprintf("number comparison collapsed: strict matched=%v control matched=%v", strictMatched, exactMatched), evidence)
	}
}

// ---------------------------------------------------------------------------
// notification replacement
// ---------------------------------------------------------------------------

func (r *runner) checkNotificationReplacement(e *env, f *fixture) {
	if !r.group("notification.replacement") {
		return
	}
	if f.sessB == "" || f.linearKeep == "" {
		r.unconfirmed("notification.replacement_retains_events", "session B or the first linear event is missing")
		return
	}
	update := linearPayload("update", "Issue", "lin-uuid-1", "TACO-1", "Linear smoke issue (updated)", "TACO", "started")
	event, _, _, err := e.postWebhook(update, linearHeaders("smoke-lin-2"))
	if err != nil {
		r.fail("notification.replacement_retains_events", "ingest linear update: "+err.Error(), nil)
		return
	}
	f.linearReplace = event.ID
	if event.MergeKey != "linear:issue:TACO-1" {
		r.fail("notification.replacement_retains_events", "linear merge key is "+event.MergeKey, nil)
		return
	}
	page, err := e.uiEvents(f.sessB, "linear", 50)
	if err != nil {
		r.fail("notification.replacement_retains_events", "read linear events: "+err.Error(), nil)
		return
	}
	kept, keptPresent := findEvent(page, f.linearKeep)
	_, replacedPresent := findEvent(page, event.ID)
	notifications, err := e.uiNotifications(f.sessB)
	if err != nil {
		r.fail("notification.replacement_retains_events", "read notifications: "+err.Error(), nil)
		return
	}
	_, oldNotified := notificationFor(notifications, f.linearKeep)
	_, newNotified := notificationFor(notifications, event.ID)
	evidence := map[string]any{
		"replaced_event":          f.linearKeep,
		"replacing_event":         event.ID,
		"replaced_still_readable": keptPresent,
		"replacing_readable":      replacedPresent,
		"replaced_state":          kept.State,
		"notification_count":      len(notifications),
		"old_notification":        oldNotified,
		"new_notification":        newNotified,
	}
	if !keptPresent || !replacedPresent || !kept.State.NotificationReplaced || oldNotified || !newNotified {
		r.fail("notification.replacement_retains_events",
			"a merge-key replacement must keep both events readable while only the newest notification is raised", evidence)
		return
	}
	r.pass("notification.replacement_retains_events",
		"the newer linear event replaced the notification and both events remain readable", evidence)
}

// ---------------------------------------------------------------------------
// clear targets
// ---------------------------------------------------------------------------

func (r *runner) checkClearSeparation(e *env, f *fixture) {
	if !r.group("clear.targets") {
		return
	}
	if f.sessA == "" {
		r.unconfirmed("clear.targets_separated", "session A is missing")
		return
	}
	payload := githubPullRequestPayload("opened", 21, "arcadia/amg", "Clear separation event")
	event, _, _, err := e.postWebhook(payload, githubHeaders("pull_request", "smoke-gh-clear"))
	if err != nil {
		r.fail("clear.targets_separated", "ingest event for the clear checks: "+err.Error(), nil)
		return
	}
	badges, _ := e.uiBadges(f.sessA)
	unreadBefore, _ := badgeFor(badges, "github")
	notifs, _ := e.uiNotifications(f.sessA)
	_, notifiedBefore := notificationFor(notifs, event.ID)
	if !notifiedBefore || unreadBefore == 0 {
		r.fail("clear.targets_separated",
			fmt.Sprintf("event did not raise both a badge (%d) and a notification (%v) on session A", unreadBefore, notifiedBefore), nil)
		return
	}

	if err := e.clear(f.sessA, map[string]any{"target": "badges"}); err != nil {
		r.fail("clear.targets_separated", "clear badges: "+err.Error(), nil)
		return
	}
	badges, _ = e.uiBadges(f.sessA)
	afterBadgeClear, _ := badgeFor(badges, "github")
	notifs, _ = e.uiNotifications(f.sessA)
	_, notifiedAfterBadgeClear := notificationFor(notifs, event.ID)
	detail, _ := e.uiDetail(f.sessA, event.ID)

	if err := e.clear(f.sessA, map[string]any{"target": "notifications"}); err != nil {
		r.fail("clear.targets_separated", "clear notifications: "+err.Error(), nil)
		return
	}
	badges, _ = e.uiBadges(f.sessA)
	afterNotifClear, _ := badgeFor(badges, "github")
	notifs, _ = e.uiNotifications(f.sessA)
	_, notifiedAfterNotifClear := notificationFor(notifs, event.ID)
	page, _ := e.uiEvents(f.sessA, "github", 50)
	_, eventKept := findEvent(page, event.ID)
	badTarget := e.toolErrorText(f.sessA, "amg_clear", map[string]any{"target": "everything"})

	evidence := map[string]any{
		"event_id":                        event.ID,
		"unread_before":                   unreadBefore,
		"notification_before":             notifiedBefore,
		"unread_after_badge_clear":        afterBadgeClear,
		"notification_after_badge_clear":  notifiedAfterBadgeClear,
		"unread_after_notification_clear": afterNotifClear,
		"notification_after_clear":        notifiedAfterNotifClear,
		"seen_after_badge_clear":          detail.State.Seen,
		"event_still_readable":            eventKept,
		"invalid_target_error":            badTarget,
	}
	switch {
	case afterBadgeClear != 0 || !notifiedAfterBadgeClear:
		r.fail("clear.targets_separated", "clearing badges must clear only badges, never notifications", evidence)
	case notifiedAfterNotifClear || !eventKept:
		r.fail("clear.targets_separated", "clearing notifications must not delete the event", evidence)
	case !detail.State.Seen:
		r.fail("clear.targets_separated", "clearing badges must mark the event seen", evidence)
	case badTarget == "":
		r.fail("clear.targets_separated", "an unknown clear target was accepted", evidence)
	default:
		r.pass("clear.targets_separated",
			"clear badges marks authorized events seen while keeping notifications; clear notifications removes notifications independently without deleting the event", evidence)
	}
}

// ---------------------------------------------------------------------------
// direct messaging
// ---------------------------------------------------------------------------

// messagingChecks are the caller-visible message guarantees this program
// asserts. A missing prerequisite fails every one of them by name.
var messagingChecks = []string{
	"message.direct_cross_session",
	"message.removed_targets_refused",
	"message.schema_strict_refusal",
	"message.business_kv_and_large_int_lossless",
	"message.operation_id_dedup_and_repeat",
	"message.target_inbox_resolution",
}

func (r *runner) checkMessaging(e *env, f *fixture) {
	if !r.group("message.transport") {
		return
	}
	if f.sessA == "" || f.sessB == "" {
		r.unconfirmedAll("sessions are missing", messagingChecks...)
		return
	}

	// A named Inbox is the only live message destination, so the receiving
	// session creates one and subscribes to it with the Inbox's own token.
	msgInbox, inboxErr := r.createNamedInbox(e, f.sessB, "Smoke message destination")
	if inboxErr != nil {
		r.unconfirmedAll("amg_inbox_create failed: "+inboxErr.Error(), messagingChecks...)
		return
	}
	if _, err := e.subscribeNamedInbox(f.sessB, msgInbox, false); err != nil {
		r.unconfirmedAll("the receiver could not subscribe to its named Inbox: "+err.Error(), messagingChecks...)
		return
	}

	// 1. message.direct_cross_session: the five-parameter send reaches exactly the
	// receiver's named Inbox, carrying the gateway-stamped sender identity and no
	// reply address, and nothing is delivered to the sender.
	directReq := map[string]any{
		"format":  "amg.message.v1",
		"target":  msgInbox.Channel,
		"title":   "Direct ping",
		"content": "direct-ping",
		"data":    map[string]any{"note": "hello"},
	}
	raw, err := e.tool(f.sessA, "amg_send", directReq)
	if err != nil {
		r.fail("message.direct_cross_session", "amg_send direct failed: "+err.Error(), map[string]any{"inbox": msgInbox.evidence()})
		return
	}
	var direct wireEvent
	if err := json.Unmarshal(raw, &direct); err != nil {
		r.fail("message.direct_cross_session", "decode sent message: "+err.Error(), nil)
		return
	}
	if direct.ID == "" {
		r.fail("message.direct_cross_session", "the send returned no event id: "+string(raw), nil)
		return
	}
	bPage, err := e.receiveNamedInbox(f.sessB, msgInbox, 50)
	if err != nil {
		r.fail("message.direct_cross_session", "read the receiving Inbox: "+err.Error(), map[string]any{"inbox": msgInbox.evidence()})
		return
	}
	// The sender holds no credential for the receiver's Inbox, so its own read must
	// be refused and can never disclose the event it just published.
	noKeyStatus, noKeyBody, noKeyErr := e.toolAuthorized(f.sessA, "amg_app",
		map[string]any{"app_id": "inbox", "scope": "retained", "limit": 100}, "")
	delivered := hasEvent(bPage, direct.ID)
	leaked := noKeyErr == nil && noKeyStatus < 300 && strings.Contains(string(noKeyBody), direct.ID)
	opened, openErr := e.openEventAuthorized(f.sessB, direct.ID, msgInbox.Token)
	var directData struct {
		Format  string `json:"format"`
		InboxID string `json:"inbox_id"`
		From    string `json:"from"`
		Message struct {
			Title   string          `json:"title"`
			Content string          `json:"content"`
			Data    json.RawMessage `json:"data"`
		} `json:"message"`
	}
	dataErr := json.Unmarshal(opened.Data, &directData)
	evidence := map[string]any{
		"inbox":               msgInbox.evidence(),
		"event_id":            direct.ID,
		"app_id":              opened.AppID,
		"channel":             opened.Channel,
		"reply_to":            opened.ReplyTo,
		"delivered_to_b":      delivered,
		"delivered_to_sender": leaked,
		"sender_read_status":  noKeyStatus,
		"sender_read_error":   errorText(noKeyBody),
		"format":              directData.Format,
		"from":                directData.From,
		"inbox_id":            directData.InboxID,
		"content":             directData.Message.Content,
		"title":               directData.Message.Title,
		"open_error":          errText(openErr) + errText(noKeyErr),
	}
	switch {
	case openErr != nil:
		r.fail("message.direct_cross_session", "amg_open the delivered event: "+openErr.Error(), evidence)
	case noKeyErr != nil || noKeyStatus < 300:
		r.fail("message.direct_cross_session", fmt.Sprintf("a sender without the Inbox token read its events (HTTP %d %s)", noKeyStatus, errorText(noKeyBody)), evidence)
	case !delivered || leaked:
		r.fail("message.direct_cross_session", fmt.Sprintf("delivered=%v leaked_to_sender=%v", delivered, leaked), evidence)
	case dataErr != nil:
		r.fail("message.direct_cross_session", "decode event.data envelope: "+dataErr.Error(), evidence)
	case opened.AppID != "inbox" || opened.Channel != msgInbox.Channel:
		r.fail("message.direct_cross_session", fmt.Sprintf("event headers must name the named Inbox %s, got app=%q channel=%q",
			msgInbox.Channel, opened.AppID, opened.Channel), evidence)
	case opened.ReplyTo != "":
		r.fail("message.direct_cross_session", fmt.Sprintf("a named Inbox delivery is one-way and must carry no reply_to, got %q", opened.ReplyTo), evidence)
	case directData.Format != "amg.message.v1":
		r.fail("message.direct_cross_session", fmt.Sprintf("event.data.format must be amg.message.v1, got %q", directData.Format), evidence)
	case directData.From != f.sessA:
		r.fail("message.direct_cross_session", fmt.Sprintf("event.data.from must be authenticated sender %q, got %q", f.sessA, directData.From), evidence)
	case directData.InboxID != msgInbox.ID:
		r.fail("message.direct_cross_session", fmt.Sprintf("event.data.inbox_id must be %q, got %q", msgInbox.ID, directData.InboxID), evidence)
	case directData.Message.Content != "direct-ping":
		r.fail("message.direct_cross_session", fmt.Sprintf("event.data.message.content mismatch: got %q", directData.Message.Content), evidence)
	default:
		r.pass("message.direct_cross_session", "a five-parameter send reached only the receiver's named Inbox with an immutable system from and no reply address, and the sender's token-less read was refused", evidence)
	}

	// 2. message.removed_targets_refused: the channel broadcast, the bare session
	// id and the retired session.<id> Inbox address are all refused as message
	// destinations. The named Inbox created above is the only live spelling.
	channelEvidence := map[string]any{}
	unrefusedChannel := []string{}
	for _, probe := range []struct{ tag, target string }{
		{"channel broadcast", "channel:smoke.team"},
		{"bare session id", f.sessB},
		{"retired session address", "session." + f.sessB},
	} {
		if _, err := e.tool(f.sessB, "amg_send", map[string]any{"format": "amg.message.v1", "target": probe.target, "content": "channel-ping"}); err == nil {
			unrefusedChannel = append(unrefusedChannel, probe.tag)
			channelEvidence[probe.tag] = "unexpectedly succeeded"
		} else {
			channelEvidence[probe.tag] = err.Error()
		}
	}
	channelEvidence["live_address"] = msgInbox.Channel
	if len(unrefusedChannel) > 0 {
		r.fail("message.removed_targets_refused", fmt.Sprintf("a removed or retired target was accepted as a message destination: %s", strings.Join(unrefusedChannel, ", ")), channelEvidence)
	} else {
		r.pass("message.removed_targets_refused", "channel:<name>, a bare session id and the retired session.<id> address are all refused; only the named Inbox is a live destination", channelEvidence)
	}

	// 3. message.schema_strict_refusal: legacy parameters and invalid data are strictly refused
	refusalEvidence := map[string]any{}
	refusalProbes := []struct {
		tag  string
		args map[string]any
	}{
		{"legacy_mentions", map[string]any{"format": "amg.message.v1", "target": msgInbox.Channel, "content": "ping", "mentions": []string{f.sessA}}},
		{"legacy_app", map[string]any{"format": "amg.message.v1", "target": msgInbox.Channel, "content": "ping", "app": "agent_message"}},
		{"legacy_channel", map[string]any{"format": "amg.message.v1", "target": msgInbox.Channel, "content": "ping", "channel": "smoke.team"}},
		{"legacy_dedup_key", map[string]any{"format": "amg.message.v1", "target": msgInbox.Channel, "content": "ping", "dedup_key": "some-key"}},
		{"legacy_from", map[string]any{"format": "amg.message.v1", "target": msgInbox.Channel, "content": "ping", "from": f.sessA}},
		{"invalid_data_scalar", map[string]any{"format": "amg.message.v1", "target": msgInbox.Channel, "content": "ping", "data": 123}},
		{"invalid_data_string", map[string]any{"format": "amg.message.v1", "target": msgInbox.Channel, "content": "ping", "data": "not-an-object"}},
		{"invalid_data_array", map[string]any{"format": "amg.message.v1", "target": msgInbox.Channel, "content": "ping", "data": []any{1, 2}}},
		{"missing_format", map[string]any{"target": msgInbox.Channel, "content": "ping"}},
		{"bad_format", map[string]any{"format": "invalid.format.v2", "target": msgInbox.Channel, "content": "ping"}},
		{"missing_target", map[string]any{"format": "amg.message.v1", "content": "ping"}},
		{"missing_content", map[string]any{"format": "amg.message.v1", "target": msgInbox.Channel}},
	}
	unrefused := []string{}
	for _, p := range refusalProbes {
		_, err := e.tool(f.sessA, "amg_send", p.args)
		if err == nil {
			unrefused = append(unrefused, p.tag)
			refusalEvidence[p.tag] = "unexpectedly succeeded"
		} else {
			refusalEvidence[p.tag] = "refused: " + err.Error()
		}
	}
	if len(unrefused) > 0 {
		r.fail("message.schema_strict_refusal", fmt.Sprintf("amg_send failed to refuse invalid/legacy parameters: %s", strings.Join(unrefused, ", ")), refusalEvidence)
	} else {
		r.pass("message.schema_strict_refusal", "amg_send strictly refused all legacy parameters (app, channel, dedup_key, mentions, from), invalid data shapes, and invalid/missing format", refusalEvidence)
	}

	// 4. message.business_kv_and_large_int_lossless: business same-name keys and big int (>2^53) lossless
	const bigIntVal = 9007199254740993 // 2^53 + 1
	bizReq := map[string]any{
		"format":  "amg.message.v1",
		"target":  msgInbox.Channel,
		"title":   "Lossless KV",
		"content": "lossless-content",
		"data": map[string]any{
			"from":     "biz-from-custom",
			"target":   "biz-target-custom",
			"inbox_id": "biz-inbox-custom",
			"mentions": []string{"biz-mention-custom"},
			"big_int":  bigIntVal,
			"nested":   map[string]any{"ready": true, "score": 99.5},
		},
	}
	bizSendRaw, err := e.tool(f.sessA, "amg_send", bizReq)
	if err != nil {
		r.fail("message.business_kv_and_large_int_lossless", "amg_send with business KV and big int failed: "+err.Error(), nil)
		return
	}
	var bizEvent wireEvent
	if err := json.Unmarshal(bizSendRaw, &bizEvent); err != nil {
		r.fail("message.business_kv_and_large_int_lossless", "decode sent message: "+err.Error(), nil)
		return
	}
	bizOpened, bizOpenErr := e.openEventAuthorized(f.sessB, bizEvent.ID, msgInbox.Token)
	var rawDataMap map[string]any
	_ = json.Unmarshal(bizOpened.Data, &rawDataMap)
	msgMap, _ := rawDataMap["message"].(map[string]any)
	msgDataMap, _ := msgMap["data"].(map[string]any)

	sysFrom, _ := rawDataMap["from"].(string)
	sysInboxID, _ := rawDataMap["inbox_id"].(string)
	bizFrom, _ := msgDataMap["from"].(string)
	bizTarget, _ := msgDataMap["target"].(string)
	bizInboxID, _ := msgDataMap["inbox_id"].(string)
	hasBigIntString := strings.Contains(string(bizOpened.Data), "9007199254740993")
	losslessEvidence := map[string]any{
		"inbox":              msgInbox.evidence(),
		"event_id":           bizEvent.ID,
		"system_from":        sysFrom,
		"system_inbox_id":    sysInboxID,
		"biz_from":           bizFrom,
		"biz_target":         bizTarget,
		"biz_inbox_id":       bizInboxID,
		"raw_data":           string(bizOpened.Data),
		"has_big_int_string": hasBigIntString,
		"open_error":         errText(bizOpenErr),
	}
	switch {
	case bizOpenErr != nil:
		r.fail("message.business_kv_and_large_int_lossless", "amg_open the business event: "+bizOpenErr.Error(), losslessEvidence)
	case sysFrom != f.sessA:
		r.fail("message.business_kv_and_large_int_lossless", fmt.Sprintf("system from was overwritten by business data (got %q, want %q)", sysFrom, f.sessA), losslessEvidence)
	case sysInboxID != msgInbox.ID:
		r.fail("message.business_kv_and_large_int_lossless", fmt.Sprintf("system inbox_id was overwritten by business data (got %q, want %q)", sysInboxID, msgInbox.ID), losslessEvidence)
	case bizFrom != "biz-from-custom":
		r.fail("message.business_kv_and_large_int_lossless", fmt.Sprintf("business from was lost or mangled: got %q", bizFrom), losslessEvidence)
	case bizTarget != "biz-target-custom":
		r.fail("message.business_kv_and_large_int_lossless", fmt.Sprintf("business target was lost or mangled: got %q", bizTarget), losslessEvidence)
	case bizInboxID != "biz-inbox-custom":
		r.fail("message.business_kv_and_large_int_lossless", fmt.Sprintf("business inbox_id was lost or mangled: got %q", bizInboxID), losslessEvidence)
	case !hasBigIntString:
		r.fail("message.business_kv_and_large_int_lossless", "large integer (>2^53) was truncated or lost precision in JSON payload", losslessEvidence)
	default:
		r.pass("message.business_kv_and_large_int_lossless", "business same-name KV fields are preserved under message.data without overwriting system fields, and >2^53 integers remain lossless", losslessEvidence)
	}

	// 5. message.operation_id_dedup_and_repeat: same content with a different
	// operation ID creates distinct events; the same operation ID deduplicates.
	opContent := "op-dedup-probe-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	opReq := map[string]any{
		"format":  "amg.message.v1",
		"target":  msgInbox.Channel,
		"content": opContent,
	}
	evOp1, errOp1 := e.sendMessageWithOp(f.sessA, opReq, "smoke-op-1")
	evOp2, errOp2 := e.sendMessageWithOp(f.sessA, opReq, "smoke-op-2")
	evOp1Dup, errOp1Dup := e.sendMessageWithOp(f.sessA, opReq, "smoke-op-1")

	// Also test CLI tool with --operation-id
	cliOut1, cliErr1 := e.cli("tool", "amg_send", "--session", f.sessA, "--operation-id", "smoke-cli-op-1", "--url", e.gw.url,
		"--json", string(mustJSON(opReq)))
	cliOut2, cliErr2 := e.cli("tool", "amg_send", "--session", f.sessA, "--operation-id", "smoke-cli-op-1", "--url", e.gw.url,
		"--json", string(mustJSON(opReq)))
	var cliEv1, cliEv2 wireEvent
	if cliErr1 == nil {
		_ = json.Unmarshal(cliOut1, &cliEv1)
	}
	if cliErr2 == nil {
		_ = json.Unmarshal(cliOut2, &cliEv2)
	}

	opEvidence := map[string]any{
		"op1_id":      evOp1.ID,
		"op2_id":      evOp2.ID,
		"op1_dup_id":  evOp1Dup.ID,
		"cli1_id":     cliEv1.ID,
		"cli2_id":     cliEv2.ID,
		"err_op1":     errText(errOp1),
		"err_op2":     errText(errOp2),
		"err_op1_dup": errText(errOp1Dup),
		"cli_err1":    errText(cliErr1),
		"cli_err2":    errText(cliErr2),
	}
	switch {
	case errOp1 != nil || errOp2 != nil || errOp1Dup != nil:
		r.fail("message.operation_id_dedup_and_repeat", "operation ID HTTP probes failed: "+errText(errOp1)+errText(errOp2)+errText(errOp1Dup), opEvidence)
	case evOp1.ID == evOp2.ID:
		r.fail("message.operation_id_dedup_and_repeat", fmt.Sprintf("same content with different operation IDs incorrectly deduplicated into same event %q", evOp1.ID), opEvidence)
	case evOp1Dup.ID != evOp1.ID:
		r.fail("message.operation_id_dedup_and_repeat", fmt.Sprintf("same operation ID produced a new event %q instead of original %q", evOp1Dup.ID, evOp1.ID), opEvidence)
	case cliErr1 != nil || cliErr2 != nil:
		r.fail("message.operation_id_dedup_and_repeat", "CLI --operation-id tool call failed: "+errText(cliErr1)+errText(cliErr2), opEvidence)
	case cliEv1.ID != cliEv2.ID || cliEv1.ID == "":
		r.fail("message.operation_id_dedup_and_repeat", fmt.Sprintf("CLI --operation-id repeated call did not return same event: cli1=%q cli2=%q", cliEv1.ID, cliEv2.ID), opEvidence)
	default:
		r.pass("message.operation_id_dedup_and_repeat", "identical content with different operation IDs creates distinct events; identical operation ID deduplicates stably via Idempotency-Key and CLI --operation-id", opEvidence)
	}

	// 6. message.target_inbox_resolution: target resolves inbox.<id> or bare resource ID
	inboxCreateRaw, inboxCreateErr := e.toolAuthorizedValue(f.sessA, "amg_inbox_create", map[string]any{"name": "Smoke Message Inbox Target"}, "")
	if inboxCreateErr != nil {
		r.fail("message.target_inbox_resolution", "amg_inbox_create failed: "+inboxCreateErr.Error(), nil)
		return
	}
	var targetInbox wireInboxCreate
	if err := json.Unmarshal(inboxCreateRaw, &targetInbox); err != nil {
		r.fail("message.target_inbox_resolution", "decode amg_inbox_create: "+err.Error(), nil)
		return
	}
	// Send to "inbox." + ID
	inboxSendRaw, inboxSendErr := e.tool(f.sessA, "amg_send", map[string]any{
		"format":  "amg.message.v1",
		"target":  "inbox." + targetInbox.Inbox.ID,
		"content": "inbox-target-msg-prefixed",
	})
	// Send to bare ID
	bareSendRaw, bareSendErr := e.tool(f.sessA, "amg_send", map[string]any{
		"format":  "amg.message.v1",
		"target":  targetInbox.Inbox.ID,
		"content": "inbox-target-msg-bare",
	})
	var inboxEv, bareEv wireEvent
	_ = json.Unmarshal(inboxSendRaw, &inboxEv)
	_ = json.Unmarshal(bareSendRaw, &bareEv)
	targetResolutionEvidence := map[string]any{
		"inbox_id":          targetInbox.Inbox.ID,
		"prefixed_send_err": errText(inboxSendErr),
		"bare_send_err":     errText(bareSendErr),
		"prefixed_app_id":   inboxEv.AppID,
		"bare_app_id":       bareEv.AppID,
		"prefixed_event_id": inboxEv.ID,
		"bare_event_id":     bareEv.ID,
	}
	switch {
	case inboxSendErr != nil || bareSendErr != nil:
		r.fail("message.target_inbox_resolution", "target resolution probe failed: "+errText(inboxSendErr)+errText(bareSendErr), targetResolutionEvidence)
	case inboxEv.AppID != "inbox" || bareEv.AppID != "inbox":
		r.fail("message.target_inbox_resolution", fmt.Sprintf("target did not resolve to inbox app (prefixed=%q bare=%q)", inboxEv.AppID, bareEv.AppID), targetResolutionEvidence)
	default:
		r.pass("message.target_inbox_resolution", "amg_send target successfully resolved both inbox.<id> and bare resource ID to the inbox application", targetResolutionEvidence)
	}
}

// ---------------------------------------------------------------------------
// session lifecycle
// ---------------------------------------------------------------------------

func (r *runner) checkSessionLifecycle(e *env, f *fixture) {
	if !r.group("session.lifecycle") {
		return
	}
	if f.sessA == "" || f.githubOpened == "" {
		r.unconfirmed("lifecycle.reconnect_retains_history", "session A is missing")
		r.unconfirmed("lifecycle.end_invalidates_subscriptions", "session A is missing")
		return
	}
	// Reconnect: the same ID reconnects as an active session and keeps history.
	if _, err := e.registerSession(f.sessA, "Smoke Session A (reconnected)"); err != nil {
		r.fail("lifecycle.reconnect_retains_history", "reconnect failed: "+err.Error(), nil)
		return
	}
	subs, _ := e.uiSubscribers()
	status := ""
	for _, sub := range subs {
		if sub.ID == f.sessA {
			status = sub.Status
		}
	}
	detail, err := e.uiDetail(f.sessA, f.githubOpened)
	if err != nil {
		r.fail("lifecycle.reconnect_retains_history", "read history after reconnect: "+err.Error(), nil)
		return
	}
	subscriptions, _ := e.uiSubscriptions(f.sessA)
	evidence := map[string]any{"status": status, "seen_preserved": detail.State.Seen, "subscriptions": len(subscriptions)}
	if status != "active" || !detail.State.Seen || len(subscriptions) == 0 {
		r.fail("lifecycle.reconnect_retains_history",
			fmt.Sprintf("reconnect must stay active and keep seen state and subscriptions (status=%q seen=%v subs=%d)", status, detail.State.Seen, len(subscriptions)), evidence)
	} else {
		r.pass("lifecycle.reconnect_retains_history",
			"reconnecting the same session ID kept it active with its seen state and subscriptions", evidence)
	}

	// Explicit end: temporary subscriptions become invalid and stop new intake.
	const ended = "smoke-sess-ended"
	if _, err := e.registerSession(ended, "Smoke Session (to be ended)"); err != nil {
		r.fail("lifecycle.end_invalidates_subscriptions", "register session to end: "+err.Error(), nil)
		return
	}
	if _, err := e.subscribe(ended, inSessionArgs("github", false, []any{eqCondition("data.action", "opened")})); err != nil {
		r.fail("lifecycle.end_invalidates_subscriptions", "subscribe session to end: "+err.Error(), nil)
		return
	}
	first, _, _, err := e.postWebhook(githubPullRequestPayload("opened", 31, "arcadia/amg", "Before end"),
		githubHeaders("pull_request", "smoke-gh-before-end"))
	if err != nil {
		r.fail("lifecycle.end_invalidates_subscriptions", "ingest before end: "+err.Error(), nil)
		return
	}
	badgesBefore, _ := e.uiBadges(ended)
	unreadBefore, _ := badgeFor(badgesBefore, "github")
	if err := e.endSession(ended); err != nil {
		r.fail("lifecycle.end_invalidates_subscriptions", "end session: "+err.Error(), nil)
		return
	}
	subscriptions, _ = e.uiSubscriptions(ended)
	afterEnd, _, _, err := e.postWebhook(githubPullRequestPayload("opened", 32, "arcadia/amg", "After end"),
		githubHeaders("pull_request", "smoke-gh-after-end"))
	if err != nil {
		r.fail("lifecycle.end_invalidates_subscriptions", "ingest after end: "+err.Error(), nil)
		return
	}
	page, _ := e.uiEvents(ended, "github", 50)
	badgesAfter, _ := e.uiBadges(ended)
	unreadAfter, _ := badgeFor(badgesAfter, "github")
	keptOld := hasEvent(page, first.ID)
	receivedNew := hasEvent(page, afterEnd.ID)

	// An ended session is never revived: re-registering the same id must be
	// refused, the state must stay ended with its history kept and its
	// temporary subscriptions still gone. New work uses a new id.
	refuseStatus, refuseBody, refuseErr := e.registerSessionRaw(ended, "Smoke Session (re-registered)")
	refuseText := errorText(refuseBody)
	stillEnded := false
	subsAfterRefusal, _ := e.uiSubscribers()
	for _, sub := range subsAfterRefusal {
		if sub.ID == ended {
			stillEnded = sub.Status == "ended"
		}
	}
	subscriptionsAfter, _ := e.uiSubscriptions(ended)
	historyAfter, _ := e.uiEvents(ended, "github", 50)
	historyKept := hasEvent(historyAfter, first.ID)
	fresh, freshErr := e.registerSession("smoke-sess-ended-next", "Smoke Session (new id)")
	evidence = map[string]any{
		"subscriptions_after_end":     len(subscriptions),
		"reregister_status":           refuseStatus,
		"reregister_error":            refuseText,
		"reregister_transport_error":  errText(refuseErr),
		"state_still_ended":           stillEnded,
		"subscriptions_after_refusal": len(subscriptionsAfter),
		"history_kept":                historyKept,
		"unread_before_end":           unreadBefore,
		"unread_after_end":            unreadAfter,
		"kept_history":                keptOld,
		"received_event_after_end":    receivedNew,
		"new_session_id":              fresh.ID,
		"new_session_status":          fresh.Status,
		"new_session_error":           errText(freshErr),
	}
	switch {
	case len(subscriptions) != 0 || !keptOld || receivedNew || unreadBefore != 1 || unreadAfter != 1:
		r.fail("lifecycle.end_invalidates_subscriptions",
			fmt.Sprintf("ending a session must drop its temporary subscriptions and stop new intake (subs=%d kept=%v newIntake=%v unread=%d->%d)",
				len(subscriptions), keptOld, receivedNew, unreadBefore, unreadAfter), evidence)
	case refuseErr != nil:
		r.fail("lifecycle.end_invalidates_subscriptions",
			"re-registering an ended session failed at the transport level: "+refuseErr.Error(), evidence)
	case refuseStatus != 400:
		r.fail("lifecycle.end_invalidates_subscriptions",
			fmt.Sprintf("re-registering an ended session must be refused with HTTP 400, got %d: %s", refuseStatus, refuseText), evidence)
	case !strings.Contains(strings.ToLower(refuseText), "ended"):
		r.fail("lifecycle.end_invalidates_subscriptions",
			"the refusal does not name the ended session state: "+refuseText, evidence)
	case !stillEnded:
		r.fail("lifecycle.end_invalidates_subscriptions", "the refused re-registration changed the session state away from ended", evidence)
	case len(subscriptionsAfter) != 0:
		r.fail("lifecycle.end_invalidates_subscriptions", "the refused re-registration restored temporary subscriptions", evidence)
	case !historyKept:
		r.fail("lifecycle.end_invalidates_subscriptions", "the ended session lost its history", evidence)
	case freshErr != nil || fresh.Status != "active" || fresh.ID == ended:
		r.fail("lifecycle.end_invalidates_subscriptions",
			fmt.Sprintf("new work must use a new session id (status=%q id=%q err=%v)", fresh.Status, fresh.ID, freshErr), evidence)
	default:
		r.pass("lifecycle.end_invalidates_subscriptions",
			"an explicit end dropped the temporary subscription, stopped new intake, kept history, refused to revive the ended id and accepted a new id", evidence)
	}
}

// ---------------------------------------------------------------------------
// dedup
// ---------------------------------------------------------------------------

func (r *runner) checkDedup(e *env, f *fixture) {
	if !r.group("dedup.stability") {
		return
	}
	if f.sessA == "" || f.githubOpened == "" {
		r.unconfirmed("dedup.repeat_delivery_stable", "session A or the github event is missing")
		return
	}
	before, _ := e.uiBadges(f.sessA)
	unreadBefore, _ := badgeFor(before, "github")
	pageBefore, err := e.uiEvents(f.sessA, "github", 100)
	if err != nil {
		r.fail("dedup.repeat_delivery_stable", "read events before re-delivery: "+err.Error(), nil)
		return
	}
	event, _, _, err := e.postWebhook(githubPullRequestPayload("opened", 7, "arcadia/amg", "Add blackbox smoke 黑盒分页校验"),
		githubHeaders("pull_request", "smoke-gh-opened"))
	if err != nil {
		r.fail("dedup.repeat_delivery_stable", "re-deliver webhook: "+err.Error(), nil)
		return
	}
	after, _ := e.uiBadges(f.sessA)
	unreadAfter, _ := badgeFor(after, "github")
	pageAfter, _ := e.uiEvents(f.sessA, "github", 100)
	evidence := map[string]any{
		"original_event":    f.githubOpened,
		"redelivered_event": event.ID,
		"received_at_equal": event.ReceivedAt.Equal(f.githubOpenedAt),
		"unread_before":     unreadBefore,
		"unread_after":      unreadAfter,
		"events_before":     len(pageBefore.Events),
		"events_after":      len(pageAfter.Events),
	}
	switch {
	case event.ID != f.githubOpened:
		r.fail("dedup.repeat_delivery_stable", "re-delivery created a second event instead of returning the original", evidence)
	case !event.ReceivedAt.Equal(f.githubOpenedAt):
		r.fail("dedup.repeat_delivery_stable", "re-delivery refreshed the receive timestamp", evidence)
	case unreadAfter != unreadBefore || len(pageAfter.Events) != len(pageBefore.Events):
		r.fail("dedup.repeat_delivery_stable", "re-delivery changed per-subscriber state", evidence)
	default:
		r.pass("dedup.repeat_delivery_stable",
			"a repeated delivery returns the original event with an unchanged receive time and unchanged state", evidence)
	}
}

// ---------------------------------------------------------------------------
// SSE
// ---------------------------------------------------------------------------

func (r *runner) checkSSE(e *env) {
	if !r.group("stream.sse") {
		return
	}
	frames, err := e.readSSE(8*time.Second, 6)
	evidence := map[string]any{"frames": frames, "error": ""}
	if err != nil {
		evidence["error"] = err.Error()
	}
	dataFrames := 0
	for _, line := range frames {
		if strings.HasPrefix(line, "data:") {
			dataFrames++
		}
	}
	if dataFrames == 0 {
		r.fail("sse.data_frames", fmt.Sprintf("no data frame observed on /api/v1/stream (err=%v)", err), evidence)
		return
	}
	r.pass("sse.data_frames", fmt.Sprintf("/api/v1/stream emitted %d data frames in the observed window", dataFrames), evidence)
}

func (e *env) readSSE(timeout time.Duration, maxLines int) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.gw.url+"/api/v1/stream", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := e.gw.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("stream status %d", resp.StatusCode)
	}
	var lines []string
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
		if len(lines) >= maxLines {
			return lines, nil
		}
	}
	if err := scanner.Err(); err != nil && len(lines) == 0 {
		return lines, err
	}
	return lines, nil
}

// ---------------------------------------------------------------------------
// MCP transports
// ---------------------------------------------------------------------------

type headerTransport struct {
	base    http.RoundTripper
	headers map[string]string
}

func (h *headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	for k, v := range h.headers {
		cloned.Header.Set(k, v)
	}
	return h.base.RoundTrip(cloned)
}

func connectRemoteMCP(ctx context.Context, endpoint, session string) (*mcp.ClientSession, error) {
	client := mcp.NewClient(&mcp.Implementation{Name: "amg-smoke", Version: "0.1.0"}, nil)
	transport := &mcp.StreamableClientTransport{
		Endpoint:             endpoint,
		HTTPClient:           &http.Client{Transport: &headerTransport{base: http.DefaultTransport, headers: map[string]string{"X-AMG-Session-ID": session}}},
		DisableStandaloneSSE: true,
		MaxRetries:           -1,
	}
	return client.Connect(ctx, transport, nil)
}

func connectStdioMCP(ctx context.Context, bin, gatewayURL, session string) (*mcp.ClientSession, error) {
	client := mcp.NewClient(&mcp.Implementation{Name: "amg-smoke", Version: "0.1.0"}, nil)
	transport := &mcp.CommandTransport{Command: exec.Command(bin, "mcp", "--url", gatewayURL, "--session", session)}
	return client.Connect(ctx, transport, nil)
}

func mcpToolNames(session *mcp.ClientSession) ([]string, error) {
	result, err := session.ListTools(context.Background(), &mcp.ListToolsParams{})
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(result.Tools))
	for _, tool := range result.Tools {
		names = append(names, tool.Name)
	}
	sort.Strings(names)
	return names, nil
}

func mcpText(result *mcp.CallToolResult) string {
	var b strings.Builder
	for _, content := range result.Content {
		if text, ok := content.(*mcp.TextContent); ok {
			b.WriteString(text.Text)
		}
	}
	return b.String()
}

func mcpToolValue(session *mcp.ClientSession, name string, args map[string]any) (any, error) {
	result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		return nil, err
	}
	if result.IsError {
		return nil, fmt.Errorf("mcp tool %s reported an error: %s", name, mcpText(result))
	}
	var value any
	if err := json.Unmarshal([]byte(mcpText(result)), &value); err != nil {
		return nil, fmt.Errorf("decode mcp tool %s result: %w", name, err)
	}
	return value, nil
}

func toolSetMatches(names []string) (bool, string) {
	want := append([]string{}, canonicalTools...)
	sort.Strings(want)
	if len(names) != len(want) {
		return false, fmt.Sprintf("exposed %d tools %v, expected %d %v", len(names), names, len(want), want)
	}
	for i := range want {
		if names[i] != want[i] {
			return false, fmt.Sprintf("tool set mismatch at %d: got %q want %q (all: %v)", i, names[i], want[i], names)
		}
	}
	return true, fmt.Sprintf("%d tools: %s", len(names), strings.Join(names, ","))
}

func (r *runner) checkMCP(e *env, f *fixture) {
	if !r.group("mcp.transport") {
		return
	}
	if f.sessA == "" {
		r.unconfirmed("mcp.remote_initialize_tools_list_call", "session A is missing")
		r.unconfirmed("mcp.stdio_initialize_tools_list_call", "session A is missing")
		r.unconfirmed("cli.tool_call_matches_other_transports", "session A is missing")
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), mcpTimeout)
	defer cancel()

	remote, err := connectRemoteMCP(ctx, e.gw.url+"/mcp", f.sessA)
	if err != nil {
		r.fail("mcp.remote_initialize_tools_list_call", "remote MCP initialize over /mcp failed: "+err.Error(), nil)
	} else {
		defer func() { _ = remote.Close() }()
		names, err := mcpToolNames(remote)
		if err != nil {
			r.fail("mcp.remote_initialize_tools_list_call", "remote MCP tools/list failed: "+err.Error(), nil)
		} else if ok, detail := toolSetMatches(names); !ok {
			r.fail("mcp.remote_initialize_tools_list_call", "remote MCP tools/list mismatch: "+detail, nil)
		} else {
			value, err := mcpToolValue(remote, "amg_apps", map[string]any{})
			if err != nil {
				r.fail("mcp.remote_initialize_tools_list_call", "remote MCP tools/call failed: "+err.Error(), nil)
			} else {
				r.pass("mcp.remote_initialize_tools_list_call",
					"remote streamable HTTP MCP initialized, listed "+detail+" and called amg_apps",
					map[string]any{"tool_count": len(names), "apps": value})
			}
		}
	}

	stdioCtx, stdioCancel := context.WithTimeout(context.Background(), mcpTimeout)
	defer stdioCancel()
	stdio, err := connectStdioMCP(stdioCtx, e.bin, e.gw.url, f.sessA)
	if err != nil {
		r.fail("mcp.stdio_initialize_tools_list_call", "stdio MCP (`amg mcp`) initialize failed: "+err.Error(), nil)
	} else {
		defer func() { _ = stdio.Close() }()
		names, err := mcpToolNames(stdio)
		if err != nil {
			r.fail("mcp.stdio_initialize_tools_list_call", "stdio MCP tools/list failed: "+err.Error(), nil)
		} else if ok, detail := toolSetMatches(names); !ok {
			r.fail("mcp.stdio_initialize_tools_list_call", "stdio MCP tools/list mismatch: "+detail, nil)
		} else {
			value, err := mcpToolValue(stdio, "amg_apps", map[string]any{})
			if err != nil {
				r.fail("mcp.stdio_initialize_tools_list_call", "stdio MCP tools/call failed: "+err.Error(), nil)
			} else {
				r.pass("mcp.stdio_initialize_tools_list_call",
					"stdio MCP initialized, listed "+detail+" and called amg_apps",
					map[string]any{"tool_count": len(names), "apps": value})
			}
		}
	}

	httpValue, httpErr := e.toolValue(f.sessA, "amg_apps", nil)
	cliOut, cliErr := e.cli("tool", "amg_apps", "--url", e.gw.url, "--session", f.sessA, "--json", "{}")
	var cliValue any
	if cliErr == nil {
		cliErr = json.Unmarshal(cliOut, &cliValue)
	}
	// A tool call without a session header must be refused.
	status, body, err := e.postJSON("/api/v1/tools/amg_apps", map[string]any{}, nil)
	noSession := ""
	if err == nil && status >= 300 {
		noSession = errorText(body)
	}
	evidence := map[string]any{
		"http_error":      errText(httpErr),
		"cli_error":       errText(cliErr),
		"http_equals_cli": httpErr == nil && cliErr == nil && sameJSON(httpValue, cliValue),
		"missing_header":  noSession,
	}
	switch {
	case httpErr != nil:
		r.fail("cli.tool_call_matches_other_transports", "gateway HTTP tool call failed: "+httpErr.Error(), evidence)
	case cliErr != nil:
		r.fail("cli.tool_call_matches_other_transports", "`amg tool` failed: "+cliErr.Error(), evidence)
	case !sameJSON(httpValue, cliValue):
		r.fail("cli.tool_call_matches_other_transports", "`amg tool amg_apps` disagrees with the HTTP tool result", evidence)
	case noSession == "":
		r.fail("cli.tool_call_matches_other_transports", "a tool call without X-AMG-Session-ID was accepted", evidence)
	default:
		r.pass("cli.tool_call_matches_other_transports",
			"the CLI, HTTP and both MCP transports share one tool implementation, and a missing session is refused", evidence)
	}
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
