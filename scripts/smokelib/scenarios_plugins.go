package smokelib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// ---------------------------------------------------------------------------
// external plugins
// ---------------------------------------------------------------------------

func (e *env) pluginByID(id string) (wirePlugin, error) {
	plugins, err := e.uiPlugins()
	if err != nil {
		return wirePlugin{}, err
	}
	for _, plugin := range plugins {
		if plugin.ID == id {
			return plugin, nil
		}
	}
	return wirePlugin{}, fmt.Errorf("plugin %q is not installed", id)
}

// sentryIssuePayload builds the documented Sentry issue webhook body
// (Sentry-Hook-Resource: issue): action, data.issue and installation, with the
// issue fields the app declares.
func sentryIssuePayload(issueID, action, substatus, lastSeen, title, level string, userCount int) map[string]any {
	status := "unresolved"
	if action == "resolved" {
		status = "resolved"
	}
	return map[string]any{
		"action": action,
		"data": map[string]any{
			"issue": map[string]any{
				"id":            issueID,
				"shortId":       "AMG-SMOKE-1",
				"title":         title,
				"culprit":       "?(smoke)",
				"level":         level,
				"status":        status,
				"substatus":     substatus,
				"url":           "https://sentry.io/api/0/organizations/amg-smoke/issues/" + issueID + "/",
				"web_url":       "https://amg-smoke.sentry.io/issues/" + issueID + "/",
				"project_url":   "https://amg-smoke.sentry.io/issues/?project=1",
				"platform":      "go",
				"type":          "error",
				"issueType":     "error",
				"issueCategory": "error",
				"count":         "3",
				"userCount":     userCount,
				"firstSeen":     "2026-10-25T09:00:00Z",
				"lastSeen":      lastSeen,
				"metadata":      map[string]any{"title": title, "type": "error", "value": title},
				"project":       map[string]any{"id": "1", "name": "amg-smoke", "slug": "amg-smoke", "platform": "go"},
			},
		},
		"installation": map[string]any{"uuid": "smoke-installation"},
	}
}

func sentryPayload(id, title, level string) map[string]any {
	return sentryIssuePayload(id, "created", "new", "2026-10-25T09:00:00Z", title, level, 3)
}

// sentryHeaders builds the documented generic webhook headers for one Sentry
// delivery. The delivery id is the identity the plugin deduplicates on: a retry
// of the same delivery repeats it, while a new state transition is a new
// delivery with its own id.
func sentryHeaders(delivery string) map[string]string {
	return map[string]string{
		"Sentry-Hook-Resource":  "issue",
		"Sentry-Hook-Timestamp": "1700000000",
		"Sentry-Delivery":       delivery,
		"Request-ID":            "request-" + delivery,
	}
}

func (r *runner) checkPlugins(e *env, f *fixture) {
	if !r.group("plugin.external") {
		return
	}

	// ---- sentry app plugin -------------------------------------------------
	sentryInstalled := false
	if _, err := os.Stat(e.sentryDir); err != nil {
		r.failPrereq("plugin.sentry_install_and_recognize",
			fmt.Sprintf("example plugin %s is missing: %v", e.sentryDir, err),
			"the repository must ship examples/plugins/sentry_app", nil)
	} else if _, err := e.cli("plugin", "install", e.sentryDir, "--url", e.gw.url); err != nil {
		r.failPrereq("plugin.sentry_install_and_recognize", "amg plugin install failed: "+err.Error(),
			"the plugin package must start over stdio JSON-RPC (`go run main.go` needs the go toolchain)", nil)
	} else {
		plugin, err := e.pluginByID("sentry")
		if err != nil {
			r.fail("plugin.sentry_install_and_recognize", err.Error(), nil)
		} else if !plugin.Enabled || len(plugin.Apps) == 0 {
			r.fail("plugin.sentry_install_and_recognize",
				fmt.Sprintf("installed plugin is enabled=%v with %d apps (error=%q)", plugin.Enabled, len(plugin.Apps), plugin.Error),
				map[string]any{"plugin": plugin})
		} else {
			sentryInstalled = true
			if _, err := e.subscribe(f.sessB, inSessionArgs("sentry", false, nil)); err != nil {
				r.fail("plugin.sentry_install_and_recognize", "subscribe session B to the sentry app: "+err.Error(), nil)
			} else {
				event, _, _, err := e.postWebhook(sentryPayload("sentry-issue-1", "Smoke: unhandled panic in checkout", "fatal"), sentryHeaders("smoke-sentry-created"))
				if err != nil {
					r.fail("plugin.sentry_install_and_recognize", "sentry webhook failed: "+err.Error(), nil)
				} else {
					f.sentryEvent = event.ID
					evidence := map[string]any{
						"plugin_id":         plugin.ID,
						"apps":              len(plugin.Apps),
						"event_id":          event.ID,
						"app_id":            event.AppID,
						"type":              event.Type,
						"summary":           event.Summary,
						"merge_key":         event.MergeKey,
						"source_verified":   event.Source.Verified,
						"source_platform":   event.Source.Platform,
						"source_request_id": event.Source.Headers["Request-ID"],
					}
					switch {
					case event.AppID != "sentry":
						r.fail("plugin.sentry_install_and_recognize",
							fmt.Sprintf("sentry webhook was not attributed to the plugin app: app_id=%q", event.AppID), evidence)
					case event.Type != "issue.created":
						r.fail("plugin.sentry_install_and_recognize",
							fmt.Sprintf("the documented created action mapped to %q, want issue.created", event.Type), evidence)
					case event.MergeKey != "sentry:issue:sentry-issue-1":
						r.fail("plugin.sentry_install_and_recognize",
							"the merge key is not anchored on the Sentry issue identity: "+event.MergeKey, evidence)
					case event.Source.Verified:
						r.fail("plugin.sentry_install_and_recognize",
							"the event claims source verification although the gateway verifies no inbound signature", evidence)
					case event.Summary.Title == "" || event.Summary.Body == "":
						r.fail("plugin.sentry_install_and_recognize", "the normalized summary is empty", evidence)
					default:
						r.pass("plugin.sentry_install_and_recognize",
							"the sentry plugin was installed through the CLI and translated a documented issue webhook through its declared app", evidence)
					}
				}
			}
		}
	}

	if sentryInstalled && f.sessB != "" {
		validate := func(conditions []any) string {
			return e.toolErrorText(f.sessB, "amg_validate", map[string]any{
				"app_id":     "sentry",
				"conditions": conditions,
			})
		}
		valid := validate([]any{eqCondition("data.data.issue.level", "fatal")})
		invalid := validate([]any{eqCondition("data.data.issue.level", "bogus")})
		unknown := validate([]any{eqCondition("data.data.issue.missing", "x")})
		existsValid := validate([]any{opCondition("data.data.issue.id", "exists", true)})
		existsInvalid := validate([]any{opCondition("data.data.issue.id", "exists", "yes")})
		gteValid := validate([]any{opCondition("data.data.issue.userCount", "gte", 2)})
		lteValid := validate([]any{opCondition("data.data.issue.userCount", "lte", 10)})
		gteStringBound := validate([]any{opCondition("data.data.issue.userCount", "gte", "2")})
		prefixValid := validate([]any{opCondition("data.data.issue.title", "prefix", "Smoke")})
		prefixNumber := validate([]any{opCondition("data.data.issue.title", "prefix", 5)})
		actorNumeric := validate([]any{opCondition("data.actor.id", "eq", 42)})
		actorString := validate([]any{opCondition("data.actor.id", "eq", "app-42")})
		actorBoolean := validate([]any{opCondition("data.actor.id", "eq", true)})
		evidence := map[string]any{
			"valid_error":         valid,
			"invalid_enum_error":  invalid,
			"unknown_field_error": unknown,
			"exists_error":        existsValid,
			"exists_type_error":   existsInvalid,
			"gte_error":           gteValid,
			"lte_error":           lteValid,
			"gte_type_error":      gteStringBound,
			"prefix_error":        prefixValid,
			"prefix_type_error":   prefixNumber,
			"actor_numeric_error": actorNumeric,
			"actor_string_error":  actorString,
			"actor_boolean_error": actorBoolean,
		}
		switch {
		case valid != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a declared sentry enum value was rejected: "+valid, evidence)
		case invalid == "":
			r.fail("plugin.sentry_schema_governs_conditions", "an out-of-enum sentry condition was accepted", evidence)
		case unknown == "":
			r.fail("plugin.sentry_schema_governs_conditions", "an undeclared sentry field path was accepted", evidence)
		case existsValid != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a boolean exists condition was rejected: "+existsValid, evidence)
		case existsInvalid == "":
			r.fail("plugin.sentry_schema_governs_conditions", "a non-boolean exists value was accepted", evidence)
		case gteValid != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a numeric gte bound was rejected: "+gteValid, evidence)
		case lteValid != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a numeric lte bound was rejected: "+lteValid, evidence)
		case gteStringBound == "":
			r.fail("plugin.sentry_schema_governs_conditions", "a string gte bound was accepted", evidence)
		case prefixValid != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a string prefix condition was rejected: "+prefixValid, evidence)
		case prefixNumber == "":
			r.fail("plugin.sentry_schema_governs_conditions", "a numeric prefix was accepted", evidence)
		case actorNumeric != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a numeric Sentry user actor id was rejected: "+actorNumeric, evidence)
		case actorString != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a string Sentry application actor id was rejected: "+actorString, evidence)
		case actorBoolean == "":
			r.fail("plugin.sentry_schema_governs_conditions", "a boolean actor id was accepted by the string/integer union", evidence)
		default:
			r.pass("plugin.sentry_schema_governs_conditions",
				"external app declarations govern eq, exists, gte, lte and prefix validation exactly like built-in apps, and the actor id union accepts both the numeric user and string application identity", evidence)
		}
	} else {
		r.unconfirmed("plugin.sentry_schema_governs_conditions", "the sentry plugin is not available")
	}

	if sentryInstalled && f.sessB != "" {
		r.checkSentryIssueLifecycle(e, f)
		r.checkSentryActorFilter(e, f)
	} else {
		r.unconfirmed("plugin.sentry_issue_lifecycle", "the sentry plugin is not available")
		r.unconfirmed("plugin.sentry_actor_identity_filter", "the sentry plugin is not available")
	}

	// ---- downstream forwarder plugin ---------------------------------------
	if _, err := os.Stat(e.slackDir); err != nil {
		r.failPrereq("plugin.slack_forward_captures_summary",
			fmt.Sprintf("example plugin %s is missing: %v", e.slackDir, err),
			"the repository must ship examples/plugins/slack_forwarder", nil)
		r.unconfirmed("plugin.slack_failure_preserves_core_state", "the forwarder plugin is not available")
		r.unconfirmed("plugin.lifecycle_disable_history_preserved", "the forwarder plugin is not available")
		r.unconfirmed("plugin.lifecycle_uninstall_history_preserved", "the forwarder plugin is not available")
		return
	}
	if _, err := e.cli("plugin", "install", e.slackDir, "--url", e.gw.url); err != nil {
		r.failPrereq("plugin.slack_forward_captures_summary", "amg plugin install failed: "+err.Error(),
			"the forwarder example must start over stdio JSON-RPC", nil)
		r.unconfirmed("plugin.slack_failure_preserves_core_state", "the forwarder plugin is not installed")
		r.unconfirmed("plugin.lifecycle_disable_history_preserved", "the forwarder plugin is not installed")
		r.unconfirmed("plugin.lifecycle_uninstall_history_preserved", "the forwarder plugin is not installed")
		return
	}
	forwarder, err := e.pluginByID("slack_forwarder")
	if err != nil {
		r.fail("plugin.slack_forward_captures_summary", err.Error(), nil)
		return
	}
	behaviorSubscription := inSessionArgs("github", false, []any{eqCondition("data.action", "opened")})
	behaviorSubscription[subscribeBehaviorsArg] = []string{"slack_forward"}
	if _, err := e.subscribe(f.sessA, behaviorSubscription); err != nil {
		r.fail("plugin.slack_forward_captures_summary", "behavior subscription failed: "+err.Error(), nil)
		return
	}
	shared := githubPullRequestPayload("opened", 41, "arcadia/amg", "Forwarded pull request")
	event, _, _, err := e.postWebhook(shared, githubHeaders("pull_request", "smoke-gh-forward"))
	if err != nil {
		r.fail("plugin.slack_forward_captures_summary", "ingest forwarded event: "+err.Error(), nil)
		return
	}
	time.Sleep(300 * time.Millisecond)
	captured := e.sink.snapshot()
	evidence := map[string]any{
		"plugin_behaviors":   forwarder.Behaviors,
		"plugin_error":       forwarder.Error,
		"capture_url":        e.sinkURL,
		"captured_requests":  len(captured),
		"declared_env_names": forwardEndpointEnvNames(e.slackDir),
	}
	if len(captured) == 0 {
		r.fail("plugin.slack_forward_captures_summary",
			fmt.Sprintf("the forwarder plugin performed no real HTTP delivery (plugin error: %q)", forwarder.Error), evidence)
	} else {
		last := captured[len(captured)-1]
		evidence["captured"] = last
		title, _ := last.Body["text"].(string)
		eventID, _ := last.Body["event_id"].(string)
		ok := strings.Contains(title, event.Summary.Title) &&
			strings.Contains(title, event.Summary.Body) &&
			eventID == event.ID
		if ok {
			r.pass("plugin.slack_forward_captures_summary",
				"the downstream behavior plugin really POSTed the event summary to the configured endpoint", evidence)
		} else {
			r.fail("plugin.slack_forward_captures_summary",
				fmt.Sprintf("forwarded payload does not carry the event summary (text=%q event_id=%q)", title, eventID), evidence)
		}
	}

	// ---- downstream failure isolation --------------------------------------
	e.sink.fail.Store(true)
	badgesBefore, _ := e.uiBadges(f.sessA)
	unreadBefore, _ := badgeFor(badgesBefore, "github")
	failEvent, _, _, ingestErr := e.postWebhook(githubPullRequestPayload("opened", 42, "arcadia/amg", "Forwarder failure event"),
		githubHeaders("pull_request", "smoke-gh-forward-fail"))
	time.Sleep(300 * time.Millisecond)
	badgesAfter, _ := e.uiBadges(f.sessA)
	unreadAfter, _ := badgeFor(badgesAfter, "github")
	notifs, _ := e.uiNotifications(f.sessA)
	_, notified := notificationFor(notifs, failEvent.ID)
	capturedAfterFailure := len(e.sink.snapshot())
	pluginAfterFailure, _ := e.pluginByID("slack_forwarder")
	e.sink.fail.Store(false)
	evidence = map[string]any{
		"ingest_error":         errText(ingestErr),
		"event_id":             failEvent.ID,
		"unread_before":        unreadBefore,
		"unread_after":         unreadAfter,
		"notification_created": notified,
		"captured_before":      len(captured),
		"captured_after":       capturedAfterFailure,
		"plugin_error":         pluginAfterFailure.Error,
	}
	switch {
	case ingestErr != nil:
		r.fail("plugin.slack_failure_preserves_core_state",
			"a failing downstream behavior broke ingestion itself: "+ingestErr.Error(), evidence)
	case failEvent.ID == "":
		r.fail("plugin.slack_failure_preserves_core_state", "ingestion did not return the event", evidence)
	case unreadAfter != unreadBefore+1:
		r.fail("plugin.slack_failure_preserves_core_state",
			fmt.Sprintf("core state was not preserved: unread %d -> %d", unreadBefore, unreadAfter), evidence)
	case !notified:
		r.fail("plugin.slack_failure_preserves_core_state", "the notification was not preserved after the downstream failure", evidence)
	default:
		r.pass("plugin.slack_failure_preserves_core_state",
			"a failing downstream plugin left ingestion, badges and notifications intact", evidence)
	}

	// Consumer check for the recorded downstream behavior outcome: the failing
	// behavior must be visible on the event. Absence of results when nothing
	// failed is not asserted.
	behaviorDetail, behaviorErr := e.uiDetail(f.sessA, failEvent.ID)
	behaviorEvidence := map[string]any{
		"event_id":         failEvent.ID,
		"read_error":       errText(behaviorErr),
		"behavior_results": behaviorDetail.BehaviorResults,
	}
	visibleFailure := false
	for _, result := range behaviorDetail.BehaviorResults {
		if result.BehaviorID == "slack_forward" && (result.Error != "" || (result.Status != "" && result.Status != "ok" && result.Status != "success")) {
			visibleFailure = true
		}
	}
	if behaviorErr != nil {
		r.fail("plugin.slack_failure_visible_in_detail", "reading the event detail failed: "+behaviorErr.Error(), behaviorEvidence)
	} else if !visibleFailure {
		r.fail("plugin.slack_failure_visible_in_detail",
			"the failing downstream behavior is not visible on the event detail", behaviorEvidence)
	} else {
		r.pass("plugin.slack_failure_visible_in_detail",
			"the failing downstream behavior is visible on the event detail", behaviorEvidence)
	}
	// ---- lifecycle: disable ------------------------------------------------
	if err := e.pluginEnabled("slack_forwarder", false); err != nil {
		r.fail("plugin.lifecycle_disable_history_preserved", "disable the forwarder: "+err.Error(), nil)
	} else {
		disabled, _ := e.pluginByID("slack_forwarder")
		capturedBefore := len(e.sink.snapshot())
		if _, _, _, err := e.postWebhook(githubPullRequestPayload("opened", 43, "arcadia/amg", "Disabled forwarder event"),
			githubHeaders("pull_request", "smoke-gh-disabled")); err != nil {
			r.fail("plugin.lifecycle_disable_history_preserved", "ingest while disabled: "+err.Error(), nil)
		} else {
			time.Sleep(300 * time.Millisecond)
			capturedAfter := len(e.sink.snapshot())
			history, _ := e.uiEvents(f.sessA, "github", 100)
			evidence := map[string]any{
				"enabled":         disabled.Enabled,
				"captured_before": capturedBefore,
				"captured_after":  capturedAfter,
				"history_events":  len(history.Events),
			}
			if disabled.Enabled || capturedAfter != capturedBefore || len(history.Events) == 0 {
				r.fail("plugin.lifecycle_disable_history_preserved",
					fmt.Sprintf("disable must stop new dispatch only (enabled=%v captured %d->%d history=%d)",
						disabled.Enabled, capturedBefore, capturedAfter, len(history.Events)), evidence)
			} else {
				r.pass("plugin.lifecycle_disable_history_preserved",
					"disabling the plugin stopped new dispatch while existing events stayed readable", evidence)
			}
		}
	}
	if sentryInstalled {
		if err := e.pluginEnabled("sentry", false); err != nil {
			r.fail("plugin.lifecycle_disable_history_preserved", "disable the sentry plugin: "+err.Error(), nil)
		} else {
			fallback, _, _, err := e.postWebhook(sentryPayload("sentry-issue-2", "Disabled sentry plugin", "error"), sentryHeaders("smoke-sentry-disabled"))
			history, _ := e.uiEvents(f.sessB, "sentry", 100)
			evidence := map[string]any{
				"fallback_app_id":    fallback.AppID,
				"fallback_verified":  fallback.Source.Verified,
				"kept_sentry_events": len(history.Events),
			}
			if err != nil || fallback.AppID != "unrecognized" || len(history.Events) == 0 {
				r.fail("plugin.lifecycle_disable_history_preserved",
					fmt.Sprintf("a disabled app must stop recognitions and keep history (app=%q err=%v history=%d)", fallback.AppID, err, len(history.Events)), evidence)
			} else {
				r.pass("plugin.lifecycle_disable_history_preserved",
					"a disabled external app stopped recognizing events, kept its historical events, and its unclaimed delivery was staged as unrecognized", evidence)
			}
		}
	}

	// ---- lifecycle: uninstall and re-install (upgrade) ---------------------
	uninstallOK := true
	for _, id := range []string{"slack_forwarder", "sentry"} {
		if err := e.pluginUninstall(id); err != nil {
			uninstallOK = false
			r.fail("plugin.lifecycle_uninstall_history_preserved", "uninstall "+id+": "+err.Error(), nil)
			break
		}
	}
	if uninstallOK {
		plugins, _ := e.uiPlugins()
		gone := 0
		for _, plugin := range plugins {
			if plugin.ID == "slack_forwarder" || plugin.ID == "sentry" {
				gone++
			}
		}
		sentryHistory, _ := e.uiEvents(f.sessB, "sentry", 100)
		githubHistory, _ := e.uiEvents(f.sessA, "github", 100)
		reinstallErr := error(nil)
		if _, err := e.cli("plugin", "install", e.sentryDir, "--url", e.gw.url); err != nil {
			reinstallErr = err
		} else if _, err := e.cli("plugin", "install", e.slackDir, "--url", e.gw.url); err != nil {
			reinstallErr = err
		}
		evidence := map[string]any{
			"uninstalled_still_listed": gone,
			"kept_sentry_events":       len(sentryHistory.Events),
			"kept_github_events":       len(githubHistory.Events),
			"reinstall_error":          errText(reinstallErr),
		}
		if gone != 0 || len(sentryHistory.Events) == 0 || len(githubHistory.Events) == 0 || reinstallErr != nil {
			r.fail("plugin.lifecycle_uninstall_history_preserved",
				fmt.Sprintf("uninstall must remove the host, keep history and allow a re-install/upgrade (gone=%d sentry=%d github=%d reinstall=%s); an app id or plugin id collision after uninstall is owned by the plugin implementation and is not worked around here",
					gone, len(sentryHistory.Events), len(githubHistory.Events), errText(reinstallErr)), evidence)
		} else {
			r.pass("plugin.lifecycle_uninstall_history_preserved",
				"uninstall removed both external plugins while every historical event stayed readable, and a re-install (upgrade) succeeded", evidence)
		}
	}
}

// checkSentryIssueLifecycle drives one Sentry issue through its real lifecycle
// over the gateway. The subscription's exists/gte/prefix filters must gate
// delivery, a regression must be a distinct event under the same merge identity,
// a replayed delivery must dedup to the same event, and the resolution must
// replace the raised notification while both events stay readable.
func (r *runner) checkSentryIssueLifecycle(e *env, f *fixture) {
	const issueID = "sentry-issue-1"
	const mergeKey = "sentry:issue:" + issueID

	filters := []any{
		opCondition("type", "in", []string{"issue.created", "issue.regressed", "issue.resolved"}),
		opCondition("data.data.issue.title", "prefix", "Smoke"),
		opCondition("data.data.issue.userCount", "gte", 2),
	}
	if _, err := e.subscribe(f.sessB, inSessionArgs("sentry", true, filters)); err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "subscribe with exists/gte/prefix filters: "+err.Error(), nil)
		return
	}

	filtered, _, _, err := e.postWebhook(
		sentryIssuePayload(issueID, "created", "new", "2026-10-25T13:00:00Z", "Smoke: excluded by userCount", "info", 1),
		sentryHeaders("smoke-sentry-filtered"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "ingest the filter-excluded sentry event: "+err.Error(), nil)
		return
	}
	regressionBody := sentryIssuePayload(issueID, "unresolved", "regressed", "2026-10-25T14:00:00Z", "Smoke: checkout panic regressed", "fatal", 4)
	regressed, _, _, err := e.postWebhook(regressionBody, sentryHeaders("smoke-sentry-regressed"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "ingest the sentry regression: "+err.Error(), nil)
		return
	}
	replay, _, _, err := e.postWebhook(regressionBody, sentryHeaders("smoke-sentry-regressed"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "replay the sentry regression: "+err.Error(), nil)
		return
	}
	resolved, _, _, err := e.postWebhook(
		sentryIssuePayload(issueID, "resolved", "ongoing", "2026-10-25T15:00:00Z", "Smoke: checkout panic resolved", "fatal", 4),
		sentryHeaders("smoke-sentry-resolved"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "ingest the sentry resolution: "+err.Error(), nil)
		return
	}

	// Reopen and resolve again with no new error: the second resolution repeats
	// the first resolution's payload exactly (same action, substatus and
	// lastSeen), so only the delivery identity separates them. A state-derived
	// dedup key would return the first resolution here and silently drop the
	// second one, leaving the reopened issue's notification unreplaced.
	reopened, _, _, err := e.postWebhook(
		sentryIssuePayload(issueID, "unresolved", "regressed", "2026-10-25T15:00:00Z", "Smoke: checkout panic regressed again", "fatal", 4),
		sentryHeaders("smoke-sentry-reopened"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "ingest the sentry reopen: "+err.Error(), nil)
		return
	}
	resolvedAgainBody := sentryIssuePayload(issueID, "resolved", "ongoing", "2026-10-25T15:00:00Z", "Smoke: checkout panic resolved", "fatal", 4)
	resolvedAgain, _, _, err := e.postWebhook(resolvedAgainBody, sentryHeaders("smoke-sentry-reopened-resolved"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "ingest the second sentry resolution: "+err.Error(), nil)
		return
	}
	resolvedAgainReplay, _, _, err := e.postWebhook(resolvedAgainBody, sentryHeaders("smoke-sentry-reopened-resolved"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "replay the second sentry resolution: "+err.Error(), nil)
		return
	}

	page, err := e.uiEvents(f.sessB, "sentry", 100)
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "read sentry events: "+err.Error(), nil)
		return
	}
	notifications, err := e.uiNotifications(f.sessB)
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "read notifications: "+err.Error(), nil)
		return
	}

	regressedRow, regressedListed := findEvent(page, regressed.ID)
	_, resolvedListed := findEvent(page, resolved.ID)
	_, reopenedListed := findEvent(page, reopened.ID)
	_, resolvedAgainListed := findEvent(page, resolvedAgain.ID)
	reopenedRow, _ := findEvent(page, reopened.ID)
	_, filteredNotified := notificationFor(notifications, filtered.ID)
	_, regressedNotified := notificationFor(notifications, regressed.ID)
	_, resolvedNotified := notificationFor(notifications, resolved.ID)
	_, reopenedNotified := notificationFor(notifications, reopened.ID)
	_, resolvedAgainNotified := notificationFor(notifications, resolvedAgain.ID)

	evidence := map[string]any{
		"filtered_event":             filtered.ID,
		"filtered_type":              filtered.Type,
		"regression_event":           regressed.ID,
		"regression_type":            regressed.Type,
		"replay_event":               replay.ID,
		"resolution_event":           resolved.ID,
		"resolution_type":            resolved.Type,
		"reopened_event":             reopened.ID,
		"reopened_type":              reopened.Type,
		"second_resolution_event":    resolvedAgain.ID,
		"second_resolution_type":     resolvedAgain.Type,
		"second_resolution_replay":   resolvedAgainReplay.ID,
		"merge_keys":                 []string{filtered.MergeKey, regressed.MergeKey, resolved.MergeKey, reopened.MergeKey, resolvedAgain.MergeKey},
		"expected_merge_key":         mergeKey,
		"filtered_notified":          filteredNotified,
		"regression_notified":        regressedNotified,
		"resolution_notified":        resolvedNotified,
		"reopened_notified":          reopenedNotified,
		"second_resolution_notified": resolvedAgainNotified,
		"regression_state_replaced":  regressedRow.State.NotificationReplaced,
		"reopened_state_replaced":    reopenedRow.State.NotificationReplaced,
		"events_readable":            []bool{regressedListed, resolvedListed, reopenedListed, resolvedAgainListed},
		"verified_flags":             []bool{filtered.Source.Verified, regressed.Source.Verified, resolved.Source.Verified},
	}

	switch {
	case filtered.Type != "issue.created" || regressed.Type != "issue.regressed" || resolved.Type != "issue.resolved" ||
		reopened.Type != "issue.regressed" || resolvedAgain.Type != "issue.resolved":
		r.fail("plugin.sentry_issue_lifecycle",
			fmt.Sprintf("actions mapped to %q/%q/%q/%q/%q, want issue.created/issue.regressed/issue.resolved/issue.regressed/issue.resolved",
				filtered.Type, regressed.Type, resolved.Type, reopened.Type, resolvedAgain.Type), evidence)
	case replay.ID != regressed.ID:
		r.fail("plugin.sentry_issue_lifecycle",
			fmt.Sprintf("a replayed delivery produced %s instead of the original %s", replay.ID, regressed.ID), evidence)
	case resolvedAgainReplay.ID != resolvedAgain.ID:
		r.fail("plugin.sentry_issue_lifecycle",
			fmt.Sprintf("replaying the second resolution's delivery produced %s instead of %s", resolvedAgainReplay.ID, resolvedAgain.ID), evidence)
	case resolvedAgain.ID == resolved.ID:
		r.fail("plugin.sentry_issue_lifecycle",
			"the second resolution returned the first resolution's event, so the transition was swallowed by dedup", evidence)
	case reopened.ID == resolved.ID || reopened.ID == resolvedAgain.ID:
		r.fail("plugin.sentry_issue_lifecycle", "the reopened issue shared an event with a resolution", evidence)
	case filtered.MergeKey != mergeKey || regressed.MergeKey != mergeKey || resolved.MergeKey != mergeKey ||
		reopened.MergeKey != mergeKey || resolvedAgain.MergeKey != mergeKey:
		r.fail("plugin.sentry_issue_lifecycle", "the issue lifecycle did not share one merge identity", evidence)
	case filtered.Source.Verified || regressed.Source.Verified || resolved.Source.Verified:
		r.fail("plugin.sentry_issue_lifecycle", "a sentry event claimed verification although the gateway verifies no inbound signature", evidence)
	case !regressedListed || !resolvedListed || !reopenedListed || !resolvedAgainListed:
		r.fail("plugin.sentry_issue_lifecycle", "not every sentry lifecycle event stayed readable", evidence)
	case filteredNotified:
		r.fail("plugin.sentry_issue_lifecycle", "a filter-excluded sentry event raised a notification", evidence)
	case regressedNotified || reopenedNotified || resolvedNotified:
		r.fail("plugin.sentry_issue_lifecycle", "a replaced sentry notification is still raised beside a newer transition", evidence)
	case !regressedRow.State.NotificationReplaced || !reopenedRow.State.NotificationReplaced:
		r.fail("plugin.sentry_issue_lifecycle", "a replaced transition is not marked notification_replaced", evidence)
	case !resolvedAgainNotified:
		r.fail("plugin.sentry_issue_lifecycle", "the second resolution did not raise the surviving notification", evidence)
	default:
		r.pass("plugin.sentry_issue_lifecycle",
			"filters gated delivery, a regression and a second resolution were distinct events under one issue identity, each replay deduplicated on its delivery identity, and every new transition replaced the previous notification", evidence)
	}
}

// checkSentryActorFilter proves the actor identity contract end to end over the
// gateway: the official payload carries a numeric id for a user actor and a
// string id for an application actor, so the app declares the union and a strict
// eq condition on the numeric id matches only the numeric event. Matching is
// observed through notifications, because the install check's unfiltered
// subscription still delivers every sentry event to the same session.
func (r *runner) checkSentryActorFilter(e *env, f *fixture) {
	const (
		check   = "plugin.sentry_actor_identity_filter"
		issueID = "sentry-actor-issue"
	)
	if _, err := e.subscribe(f.sessB, inSessionArgs("sentry", true, []any{opCondition("data.actor.id", "eq", 42)})); err != nil {
		r.fail(check, "subscribe with a numeric actor id filter: "+err.Error(), nil)
		return
	}
	numericBody := sentryIssuePayload(issueID, "created", "new", "2026-10-25T16:00:00Z", "Actor: numeric user", "error", 1)
	numericBody["actor"] = map[string]any{"type": "user", "id": 42, "name": "Smoke User"}
	stringBody := sentryIssuePayload(issueID, "created", "new", "2026-10-25T16:05:00Z", "Actor: string application", "error", 1)
	stringBody["actor"] = map[string]any{"type": "application", "id": "42", "name": "Smoke App"}
	numeric, _, _, err := e.postWebhook(numericBody, sentryHeaders("smoke-sentry-actor-numeric"))
	if err != nil {
		r.fail(check, "ingest the numeric actor webhook: "+err.Error(), nil)
		return
	}
	stringActor, _, _, err := e.postWebhook(stringBody, sentryHeaders("smoke-sentry-actor-string"))
	if err != nil {
		r.fail(check, "ingest the string actor webhook: "+err.Error(), nil)
		return
	}
	notifications, err := e.uiNotifications(f.sessB)
	if err != nil {
		r.fail(check, "read notifications: "+err.Error(), nil)
		return
	}
	_, numericNotified := notificationFor(notifications, numeric.ID)
	_, stringNotified := notificationFor(notifications, stringActor.ID)
	// The published schema must agree with the runtime on the value shape the
	// field still allows: a fractional gte bound is refused by both surfaces, and
	// an integral one is accepted by both. A schema that published the bare
	// number shape would accept 42.5 while the runtime rejects it.
	publishedAccepts := func(request string) bool {
		entry, _, err := e.toolSchema("amg_subscribe")
		if err != nil {
			return false
		}
		input, ok := toolInputSchema(entry)
		if !ok {
			return false
		}
		compiled, err := compileInputSchema(input)
		if err != nil {
			return false
		}
		arguments, err := jsonschema.UnmarshalJSON(strings.NewReader(request))
		if err != nil {
			return false
		}
		return compiled.Validate(arguments) == nil
	}
	runtimeError := func(value any) string {
		return e.toolErrorText(f.sessB, "amg_validate", map[string]any{
			"app_id":     "sentry",
			"conditions": []any{opCondition("data.actor.id", "gte", value)},
		})
	}
	publishedInteger := publishedAccepts(`{"app":"sentry","filters":[{"path":"data.actor.id","op":"gte","value":42}]}`)
	publishedFraction := publishedAccepts(`{"app":"sentry","filters":[{"path":"data.actor.id","op":"gte","value":42.5}]}`)
	runtimeInteger := runtimeError(42)
	runtimeFraction := runtimeError(42.5)
	evidence := map[string]any{
		"numeric_event":            numeric.ID,
		"string_event":             stringActor.ID,
		"numeric_notified":         numericNotified,
		"string_notified":          stringNotified,
		"numeric_dedup_key":        numeric.DedupKey,
		"string_dedup_key":         stringActor.DedupKey,
		"published_actor_gte_int":  publishedInteger,
		"published_actor_gte_frac": publishedFraction,
		"runtime_actor_gte_int":    runtimeInteger,
		"runtime_actor_gte_frac":   runtimeFraction,
	}
	switch {
	case !numericNotified:
		r.fail(check, "the numeric Sentry user actor id 42 did not reach the subscription that filters on it", evidence)
	case stringNotified:
		r.fail(check, "the string actor id \"42\" matched a numeric eq 42 condition", evidence)
	case numeric.DedupKey == stringActor.DedupKey:
		r.fail(check, "two different deliveries shared one dedup key", evidence)
	case !publishedInteger || runtimeInteger != "":
		r.fail(check, "an integral gte bound on the string|integer actor id is not accepted by both the published schema and the runtime", evidence)
	case publishedFraction || runtimeFraction == "":
		r.fail(check, "a fractional gte bound on the actor id is not refused by both the published schema and the runtime", evidence)
	default:
		r.pass(check, "a numeric Sentry user actor id is filterable and matches exact numeric eq while a string application actor id does not, different deliveries carry distinct dedup identities, and the published actor-id bound schema agrees with the runtime", evidence)
	}
}

func (e *env) pluginEnabled(id string, enabled bool) error {
	status, body, err := e.do(http.MethodPut, "/api/v1/plugins/"+id+"/enabled",
		mustJSON(map[string]any{"enabled": enabled}), nil)
	if err != nil {
		return err
	}
	if status >= 300 {
		return fmt.Errorf("HTTP %d: %s", status, errorText(body))
	}
	return nil
}

func (e *env) pluginUninstall(id string) error {
	status, body, err := e.do(http.MethodDelete, "/api/v1/plugins/"+id, nil, nil)
	if err != nil {
		return err
	}
	if status >= 300 {
		return fmt.Errorf("HTTP %d: %s", status, errorText(body))
	}
	return nil
}

func (e *env) pluginInstall(path string) error {
	if _, err := e.cli("plugin", "install", path, "--url", e.gw.url); err != nil {
		return err
	}
	return nil
}

// ---------------------------------------------------------------------------
// live MCP tool definitions follow the catalog
// ---------------------------------------------------------------------------

// checkCatalogRefresh proves the live MCP tool list follows catalog changes instead of
// keeping the definitions the gateway captured when it started. The app a plugin
// declares must be offered as a subscribe discriminator with its declared filter paths
// and values while the plugin is installed, must stop being offered once the plugin is
// uninstalled, and must come back after it is installed again. Every read uses a fresh
// MCP client, so each one observes what a host is served at that moment, and the
// uninstall plus install go through the public routes. The plugin is left installed, as
// the preceding lifecycle checks left it.
func (r *runner) checkCatalogRefresh(e *env, f *fixture) {
	if !r.group("catalog.schema") && !r.group("catalog.refresh") {
		return
	}
	const name = "schema.catalog_refresh_on_install"
	if f.sessB == "" {
		r.unconfirmed(name, "session B was not registered")
		return
	}
	if _, err := os.Stat(e.sentryDir); err != nil {
		r.failPrereq(name, fmt.Sprintf("example plugin %s is missing: %v", e.sentryDir, err),
			"the repository must ship examples/plugins/sentry_app", nil)
		return
	}
	if _, err := e.pluginByID("sentry"); err != nil {
		if err := e.pluginInstall(e.sentryDir); err != nil {
			r.failPrereq(name, "installing sentry plugin for catalog refresh failed: "+err.Error(),
				"the example plugin must start over stdio JSON-RPC (`go run main.go` needs the go toolchain)", nil)
			return
		}
	}

	// Read 1 observes the app of a real earlier install; read 2 observes it after this
	// check's uninstall; read 3 observes it again after this check's own install, so
	// both transitions are exercised and the install that follows is a real one.
	installedSchema, installedErr := mcpSubscribeSchema(e, f.sessB)
	installedApp, installedPaths, installedValues := subscribeAppBranch(installedSchema, "sentry")
	uninstallErr := e.pluginUninstall("sentry")
	removedSchema, removedErr := mcpSubscribeSchema(e, f.sessB)
	removedApp, removedPaths, removedValues := subscribeAppBranch(removedSchema, "sentry")
	reinstallErr := e.pluginInstall(e.sentryDir)
	reinstalledSchema, reinstalledErr := mcpSubscribeSchema(e, f.sessB)
	reinstalledApp, reinstalledPaths, _ := subscribeAppBranch(reinstalledSchema, "sentry")
	evidence := map[string]any{
		"installed_app":     installedApp,
		"installed_paths":   sortedStrings(installedPaths),
		"installed_values":  sortedStrings(installedValues),
		"installed_error":   errText(installedErr),
		"uninstall_error":   errText(uninstallErr),
		"removed_app":       removedApp,
		"removed_paths":     sortedStrings(removedPaths),
		"removed_values":    sortedStrings(removedValues),
		"removed_error":     errText(removedErr),
		"reinstall_error":   errText(reinstallErr),
		"reinstalled_app":   reinstalledApp,
		"reinstalled_paths": sortedStrings(reinstalledPaths),
		"reinstalled_error": errText(reinstalledErr),
	}
	switch {
	case installedErr != nil || removedErr != nil || reinstalledErr != nil:
		r.fail(name, "reading the live MCP subscribe schema failed: "+
			errText(installedErr)+errText(removedErr)+errText(reinstalledErr), evidence)
	case uninstallErr != nil:
		r.fail(name, "uninstalling the sentry plugin failed: "+uninstallErr.Error(), evidence)
	case !installedApp || !installedPaths["data.data.issue.level"]:
		r.fail(name, "the installed app's discriminator or declared filter path is missing from the live MCP subscribe schema", evidence)
	case !installedValues["fatal"] || !installedValues["error"]:
		r.fail(name, "the installed app's declared filter values are missing from the live MCP subscribe schema", evidence)
	case removedApp || len(removedPaths) != 0 || len(removedValues) != 0:
		r.fail(name, "the uninstalled app is still offered as a subscribe discriminator by the live MCP schema", evidence)
	case reinstallErr != nil:
		r.fail(name, "re-installing the sentry plugin failed: "+reinstallErr.Error(), evidence)
	case !reinstalledApp || !reinstalledPaths["data.data.issue.level"]:
		r.fail(name, "the freshly installed app was not published to the live MCP subscribe schema", evidence)
	default:
		r.pass(name,
			"the live MCP subscribe schema exposed the installed app's discriminator and filter enums, dropped it after uninstall and exposed it again after a real install", evidence)
	}
}

// mcpSubscribeSchema connects a fresh MCP client to the gateway and returns the
// amg_subscribe input schema the live server publishes right now.
func mcpSubscribeSchema(e *env, session string) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), mcpTimeout)
	defer cancel()
	client, err := connectRemoteMCP(ctx, e.gw.url+"/mcp", session)
	if err != nil {
		return nil, fmt.Errorf("connect remote MCP: %w", err)
	}
	defer func() { _ = client.Close() }()
	listed, err := client.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil {
		return nil, fmt.Errorf("remote MCP tools/list: %w", err)
	}
	for _, tool := range listed.Tools {
		if tool.Name != "amg_subscribe" {
			continue
		}
		schema, ok := tool.InputSchema.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("the served amg_subscribe input schema decodes as %T", tool.InputSchema)
		}
		return schema, nil
	}
	return nil, errors.New("the remote MCP tool list does not offer amg_subscribe")
}

func resolveSchemaRef(defs map[string]any, node map[string]any) map[string]any {
	if node == nil {
		return nil
	}
	ref, _ := node["$ref"].(string)
	if strings.HasPrefix(ref, "#/$defs/") && defs != nil {
		key := strings.TrimPrefix(ref, "#/$defs/")
		if target, ok := defs[key].(map[string]any); ok {
			return target
		}
	}
	return node
}

func collectSchemaEnumValues(defs map[string]any, raw map[string]any, values map[string]bool) {
	value := resolveSchemaRef(defs, raw)
	if value == nil {
		return
	}
	for _, declared := range schemaEnumValues(value) {
		values[declared] = true
	}
	if inItems, ok := value["items"].(map[string]any); ok {
		for _, declared := range schemaEnumValues(resolveSchemaRef(defs, inItems)) {
			values[declared] = true
		}
	}
	for _, scalar := range objectItems(value["anyOf"]) {
		for _, declared := range schemaEnumValues(resolveSchemaRef(defs, scalar)) {
			values[declared] = true
		}
	}
}

// subscribeAppBranch finds the discriminator branch the subscribe schema publishes for
// one app id and returns the filter paths and filter values that branch declares, so a
// check can assert the real published enum instead of the tool name alone.
func subscribeAppBranch(schema map[string]any, appID string) (bool, map[string]bool, map[string]bool) {
	paths := map[string]bool{}
	values := map[string]bool{}
	found := false
	defs, _ := schema["$defs"].(map[string]any)
	for _, branch := range objectItems(schema["oneOf"]) {
		properties, _ := branch["properties"].(map[string]any)
		if !schemaEnumHas(properties["app"], appID) {
			continue
		}
		found = true
		filters, _ := properties["filters"].(map[string]any)
		items, _ := filters["items"].(map[string]any)
		for _, alternative := range objectItems(items["oneOf"]) {
			fields, _ := alternative["properties"].(map[string]any)
			for _, path := range schemaEnumValues(fields["path"]) {
				paths[path] = true
			}
			if value, ok := fields["value"].(map[string]any); ok {
				collectSchemaEnumValues(defs, value, values)
			}
			for _, constraint := range objectItems(alternative["allOf"]) {
				resolved := resolveSchemaRef(defs, constraint)
				for _, opCase := range objectItems(resolved["oneOf"]) {
					caseProps, _ := opCase["properties"].(map[string]any)
					if value, ok := caseProps["value"].(map[string]any); ok {
						collectSchemaEnumValues(defs, value, values)
					}
				}
			}
		}
	}
	return found, paths, values
}

// objectItems returns the object entries of a decoded JSON array.
func objectItems(value any) []map[string]any {
	entries, _ := value.([]any)
	objects := make([]map[string]any, 0, len(entries))
	for _, entry := range entries {
		if object, ok := entry.(map[string]any); ok {
			objects = append(objects, object)
		}
	}
	return objects
}

// schemaEnumValues returns the string values a decoded schema node declares in its enum.
func schemaEnumValues(node any) []string {
	object, _ := node.(map[string]any)
	entries, _ := object["enum"].([]any)
	values := make([]string, 0, len(entries))
	for _, entry := range entries {
		if text, ok := entry.(string); ok {
			values = append(values, text)
		}
	}
	return values
}

// schemaEnumHas reports whether a decoded schema node declares value in its enum.
func schemaEnumHas(node any, value string) bool {
	for _, declared := range schemaEnumValues(node) {
		if declared == value {
			return true
		}
	}
	return false
}

// sortedStrings returns the members of a set in a stable order for evidence.
func sortedStrings(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for member := range set {
		out = append(out, member)
	}
	sort.Strings(out)
	return out
}

func mustJSON(value any) []byte {
	raw, err := json.Marshal(value)
	if err != nil {
		return []byte("null")
	}
	return raw
}
