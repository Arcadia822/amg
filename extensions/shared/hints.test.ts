import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
	createInitialAttentionState,
	formatUnreadHint,
	selectUnreadHint,
	canAttachUnreadContext,
	parseAppsBadgeResult,
	applyBadgeResult,
	handleToolAttentionEffects,
	invalidateAttentionBadges,
	resetAttentionOnSessionChange,
	SNAPSHOT_FRESHNESS_MS,
	DISPLAY_THROTTLE_MS,
	createInitialSubscriptionContext,
	formatSubscriptionLine,
	isSessionSubscription,
	projectSubscriptionContext,
	selectSubscriptionContext,
	applySubscriptionList,
	failSubscriptionContext,
	attachContextBlocks,
	parseSubscriptionRecords,
	SUBSCRIPTION_LINE_MAX,
	SUBSCRIPTION_BLOCK_MAX,
	SUBSCRIPTION_MAX_LINES,
	SubscriptionRefresher,
	type BadgeSnapshot,
	type AttentionState,
	type SubscriptionRecord,
} from "./hints.js";

describe("AMG Unread Hints - Attention Logic & Race Safety", () => {
	it("formats unread hint with local timestamp and total count", () => {
		const fixedDate = new Date(2026, 9, 24, 14, 32, 0);
		const snapshot: BadgeSnapshot = {
			sessionId: "sess_test",
			sessionGeneration: 1,
			badgeGeneration: 0,
			fetchedAt: fixedDate.getTime(),
			total: 3,
			apps: [{ appId: "inbox", unread: 3 }],
		};

		const formatted = formatUnreadHint(snapshot);
		assert.equal(formatted, "AMG 截至 14:32 有 3 条未读，可用 amg_apps 查看。可自行决定何时查看。");
	});

	it("selectUnreadHint returns hint when fresh, then throttles for 10 minutes", () => {
		const state = createInitialAttentionState();
		const t0 = 10_000_000;
		state.snapshot = {
			sessionId: "sess_1",
			sessionGeneration: 1,
			badgeGeneration: 0,
			fetchedAt: t0,
			total: 2,
			apps: [{ appId: "inbox", unread: 2 }],
		};

		const hint1 = selectUnreadHint(state, t0 + 1000);
		assert.ok(hint1 !== null);
		assert.equal(state.lastShownAt, t0 + 1000);

		const hintThrottled = selectUnreadHint(state, t0 + 5000);
		assert.equal(hintThrottled, null);

		const hintJustBefore = selectUnreadHint(state, t0 + 1000 + DISPLAY_THROTTLE_MS - 1);
		assert.equal(hintJustBefore, null);

		const tAfter = t0 + 1000 + DISPLAY_THROTTLE_MS + 1;
		state.snapshot = {
			sessionId: "sess_1",
			sessionGeneration: 1,
			badgeGeneration: 0,
			fetchedAt: tAfter,
			total: 2,
			apps: [{ appId: "inbox", unread: 2 }],
		};
		const hintAfter = selectUnreadHint(state, tAfter);
		assert.ok(hintAfter !== null);
		assert.equal(state.lastShownAt, tAfter);
	});

	it("selectUnreadHint rejects snapshot older than SNAPSHOT_FRESHNESS_MS (120s) or future timestamps", () => {
		const state = createInitialAttentionState();
		const t0 = 10_000_000;
		state.snapshot = {
			sessionId: "sess_1",
			sessionGeneration: 1,
			badgeGeneration: 0,
			fetchedAt: t0,
			total: 1,
			apps: [{ appId: "inbox", unread: 1 }],
		};

		assert.equal(selectUnreadHint(state, t0 + SNAPSHOT_FRESHNESS_MS + 1), null);
		assert.equal(selectUnreadHint(state, t0 - 1000), null);
	});

	it("selectUnreadHint returns null when total is zero or badgeGeneration mismatched", () => {
		const state = createInitialAttentionState();
		const t0 = 10_000_000;

		assert.equal(selectUnreadHint(state, t0), null);

		state.snapshot = {
			sessionId: "sess_1",
			sessionGeneration: 1,
			badgeGeneration: 0,
			fetchedAt: t0,
			total: 0,
			apps: [],
		};
		assert.equal(selectUnreadHint(state, t0), null);

		state.snapshot = {
			sessionId: "sess_1",
			sessionGeneration: 1,
			badgeGeneration: 0,
			fetchedAt: t0,
			total: 3,
			apps: [{ appId: "inbox", unread: 3 }],
		};
		state.badgeGeneration = 1;
		assert.equal(selectUnreadHint(state, t0), null);
	});

	it("canAttachUnreadContext protects message structure and rejects injection during tool calls", () => {
		const normalUserTurn = [
			{ role: "user", content: "What is my status?" },
		];
		assert.equal(canAttachUnreadContext(normalUserTurn), true);

		const assistantToolCallTurn = [
			{ role: "user", content: "Check files" },
			{
				role: "assistant",
				content: [{ type: "toolCall", id: "call_1", name: "read" }],
			},
		];
		assert.equal(canAttachUnreadContext(assistantToolCallTurn), false);

		const toolResultPendingSecondCall = [
			{ role: "user", content: "Check files" },
			{
				role: "assistant",
				content: [
					{ type: "toolCall", id: "call_1", name: "read" },
					{ type: "toolCall", id: "call_2", name: "read" },
				],
			},
			{ role: "toolResult", toolCallId: "call_1", content: [] },
		];
		assert.equal(canAttachUnreadContext(toolResultPendingSecondCall), false);

		const trailingToolResult = [
			{ role: "user", content: "Check files" },
			{
				role: "assistant",
				content: [{ type: "toolCall", id: "call_1", name: "read" }],
			},
			{ role: "toolResult", toolCallId: "call_1", content: [] },
		];
		assert.equal(canAttachUnreadContext(trailingToolResult), false);
	});

	it("attachContextBlocks returns a real message union and preserves original messages non-mutatingly", () => {
		const original = [{ role: "user", content: "Status" }];
		const hint = "AMG 截至 14:00 有 2 条未读，可用 amg_apps 查看。可自行决定何时查看。";

		const attached = attachContextBlocks(original, [hint]);
		assert.equal(attached.length, 2);
		assert.equal(original.length, 1);

		const hintMessage = attached[1];
		assert.equal(hintMessage.role, "user");
		assert.equal(hintMessage.synthetic, true);
		assert.deepEqual(hintMessage.content, [{ type: "text", text: hint }]);
	});

	it("attachContextBlocks works with AgentMessage without index signature and mutable content block array", () => {
		type MockAgentMessage =
			| { role: "user"; content: Array<{ type: "text"; text: string }> }
			| { role: "assistant"; content: Array<{ type: "text"; text: string }> };

		const messages: MockAgentMessage[] = [
			{ role: "user", content: [{ type: "text", text: "Hello" }] },
		];

		const res = attachContextBlocks(messages, ["AMG 未读提示"]);
		assert.equal(res.length, 2);
		const last = res[1];
		assert.equal(last.role, "user");
		assert.equal(Array.isArray(last.content), true);
		last.content.push({ type: "text", text: "second block" });
		assert.equal(last.content.length, 2);
	});

	it("parseAppsBadgeResult validates safe non-negative finite integer and rejects malformed shapes", () => {
		const validJson = JSON.stringify([
			{ app: { id: "inbox" }, unread_count: 3 },
			{ app: { id: "github" }, unread_count: 1 },
		]);
		const valid = parseAppsBadgeResult(validJson);
		assert.ok(valid !== null);
		assert.equal(valid.total, 4);
		assert.equal(valid.apps.length, 2);

		assert.equal(parseAppsBadgeResult("not a json string"), null);
		assert.equal(parseAppsBadgeResult({ not: "an array" }), null);

		const negative = JSON.stringify([{ app: { id: "inbox" }, unread_count: -1 }]);
		assert.equal(parseAppsBadgeResult(negative), null);

		const floatVal = JSON.stringify([{ app: { id: "inbox" }, unread_count: 2.5 }]);
		assert.equal(parseAppsBadgeResult(floatVal), null);

		const missingAppId = JSON.stringify([{ unread_count: 3 }]);
		assert.equal(parseAppsBadgeResult(missingAppId), null);
	});

	it("applyBadgeResult discards late-arriving responses across badgeGeneration increments (race condition)", () => {
		const state = createInitialAttentionState();
		const sessionId = "sess_race";
		const sessionGen = 1;

		const req1BadgeGen = state.badgeGeneration;

		invalidateAttentionBadges(state);
		assert.equal(state.badgeGeneration, 1);

		const parsedOld = { total: 5, apps: [{ appId: "inbox", unread: 5 }] };
		const appliedLate = applyBadgeResult(
			state,
			{ sessionId, sessionGeneration: sessionGen, badgeGeneration: req1BadgeGen },
			{ activeSessionId: sessionId, sessionGeneration: sessionGen, aborted: false },
			parsedOld,
			Date.now(),
		);
		assert.equal(appliedLate, false);
		assert.equal(state.snapshot, null);

		const req2BadgeGen = state.badgeGeneration;
		const parsedNew = { total: 1, apps: [{ appId: "inbox", unread: 1 }] };
		const appliedCurrent = applyBadgeResult(
			state,
			{ sessionId, sessionGeneration: sessionGen, badgeGeneration: req2BadgeGen },
			{ activeSessionId: sessionId, sessionGeneration: sessionGen, aborted: false },
			parsedNew,
			Date.now(),
		);
		assert.equal(appliedCurrent, true);
		assert.equal(state.snapshot?.total, 1);
	});

	it("applyBadgeResult discards late-arriving responses across session switch and aborted requests", () => {
		const state = createInitialAttentionState();
		const parsed = { total: 2, apps: [{ appId: "inbox", unread: 2 }] };

		const appliedSwitchedSession = applyBadgeResult(
			state,
			{ sessionId: "sess_A", sessionGeneration: 1, badgeGeneration: 0 },
			{ activeSessionId: "sess_B", sessionGeneration: 2, aborted: false },
			parsed,
			Date.now(),
		);
		assert.equal(appliedSwitchedSession, false);
		assert.equal(state.snapshot, null);

		const appliedAborted = applyBadgeResult(
			state,
			{ sessionId: "sess_A", sessionGeneration: 1, badgeGeneration: 0 },
			{ activeSessionId: "sess_A", sessionGeneration: 1, aborted: true },
			parsed,
			Date.now(),
		);
		assert.equal(appliedAborted, false);
		assert.equal(state.snapshot, null);
	});

	it("applyBadgeResult invalidates and clears old snapshot on malformed result (null)", () => {
		const state = createInitialAttentionState();
		state.snapshot = {
			sessionId: "sess_1",
			sessionGeneration: 1,
			badgeGeneration: 0,
			fetchedAt: Date.now(),
			total: 5,
			apps: [{ appId: "inbox", unread: 5 }],
		};

		const appliedMalformed = applyBadgeResult(
			state,
			{ sessionId: "sess_1", sessionGeneration: 1, badgeGeneration: 0 },
			{ activeSessionId: "sess_1", sessionGeneration: 1, aborted: false },
			null,
			Date.now(),
		);
		assert.equal(appliedMalformed, false);
		assert.equal(state.snapshot, null);
		assert.equal(state.badgeGeneration, 1);
	});

	it("handleToolAttentionEffects guards session switch and invalidates only on open or clear badges", () => {
		const state = createInitialAttentionState();
		state.snapshot = {
			sessionId: "sess_1",
			sessionGeneration: 1,
			badgeGeneration: 0,
			fetchedAt: Date.now(),
			total: 4,
			apps: [{ appId: "inbox", unread: 4 }],
		};

		const onClearNotifs = handleToolAttentionEffects(
			state,
			"amg_clear",
			{ target: "notifications" },
			1,
			1,
			"sess_1",
			"sess_1",
		);
		assert.equal(onClearNotifs.shouldRefreshBadges, false);
		assert.ok(state.snapshot !== null);
		assert.equal(state.badgeGeneration, 0);

		const onClearBadges = handleToolAttentionEffects(
			state,
			"amg_clear",
			{ target: "badges" },
			1,
			1,
			"sess_1",
			"sess_1",
		);
		assert.equal(onClearBadges.shouldRefreshBadges, true);
		assert.equal(state.snapshot, null);
		assert.equal(state.badgeGeneration, 1);

		state.snapshot = {
			sessionId: "sess_1",
			sessionGeneration: 1,
			badgeGeneration: 1,
			fetchedAt: Date.now(),
			total: 2,
			apps: [{ appId: "inbox", unread: 2 }],
		};
		const onOpen = handleToolAttentionEffects(
			state,
			"amg_open",
			{ event_id: "evt_1" },
			1,
			1,
			"sess_1",
			"sess_1",
		);
		assert.equal(onOpen.shouldRefreshBadges, true);
		assert.equal(state.snapshot, null);
		assert.equal(state.badgeGeneration, 2);

		state.snapshot = {
			sessionId: "sess_2",
			sessionGeneration: 2,
			badgeGeneration: 2,
			fetchedAt: Date.now(),
			total: 7,
			apps: [{ appId: "inbox", unread: 7 }],
		};
		const onLateOpenAfterSwitch = handleToolAttentionEffects(
			state,
			"amg_open",
			{ event_id: "evt_old" },
			1,
			2,
			"sess_1",
			"sess_2",
		);
		assert.equal(onLateOpenAfterSwitch.shouldRefreshBadges, false);
		assert.ok(state.snapshot !== null);
		assert.equal(state.snapshot?.total, 7);
		assert.equal(state.badgeGeneration, 2);
	});

	it("resetAttentionOnSessionChange clears snapshot, bumps badgeGeneration and resets display throttle", () => {
		const state = createInitialAttentionState();
		state.snapshot = {
			sessionId: "sess_1",
			sessionGeneration: 1,
			badgeGeneration: 0,
			fetchedAt: Date.now(),
			total: 3,
			apps: [{ appId: "inbox", unread: 3 }],
		};
		state.lastShownAt = Date.now();

		resetAttentionOnSessionChange(state);
		assert.equal(state.snapshot, null);
		assert.equal(state.badgeGeneration, 1);
		assert.equal(state.lastShownAt, null);
	});
});

function subscriptionRecord(overrides: Partial<SubscriptionRecord> = {}): SubscriptionRecord {
	return {
		id: "sub_1",
		mode: "in-session",
		owner_id: "sess_a",
		app: "github",
		filters: [],
		"enable-notify": false,
		once: false,
		enabled: true,
		status: "active",
		...overrides,
	};
}

describe("AMG Subscription Context - exact bounded projection", () => {
	const now = Date.UTC(2026, 10, 2, 10, 0, 0);

	it("keeps each operator distinct and every path verbatim", () => {
		assert.equal(
			formatSubscriptionLine(subscriptionRecord({ filters: [{ path: "type", op: "eq", value: "issues.opened" }] }))?.text,
			"github on type=issues.opened -> badge",
		);
		assert.equal(
			formatSubscriptionLine(subscriptionRecord({ filters: [{ path: "data.n", op: "gte", value: 15 }] }))?.text,
			"github on data.n>=15 -> badge",
		);
		assert.equal(
			formatSubscriptionLine(subscriptionRecord({ filters: [{ path: "data.n", op: "lte", value: 20 }] }))?.text,
			"github on data.n<=20 -> badge",
		);
		assert.equal(
			formatSubscriptionLine(subscriptionRecord({ filters: [{ path: "data.ref", op: "prefix", value: "refs/" }] }))?.text,
			"github on data.ref^=refs/ -> badge",
		);
		assert.equal(
			formatSubscriptionLine(subscriptionRecord({ filters: [{ path: "data.body", op: "exists", value: false }] }))?.text,
			"github on data.body !exists -> badge",
		);
		assert.equal(
			formatSubscriptionLine(subscriptionRecord({ filters: [{ path: "data.label", op: "in", value: ["bug", "ui"] }] }))?.text,
			"github on data.label in (bug,ui) -> badge",
		);
	});

	it("preserves the JSON type of a value instead of dropping quotes", () => {
		const text = formatSubscriptionLine(
			subscriptionRecord({ filters: [{ path: "data.number", op: "eq", value: "15" }] }),
		)?.text;
		assert.equal(text, 'github on data.number="15" -> badge');
	});

	it("states an empty filter list as a wildcard and never invents a predicate", () => {
		assert.equal(formatSubscriptionLine(subscriptionRecord())?.text, "github on * -> badge");
	});

	it("renders a repository name and a session channel exactly when they fit", () => {
		const repo = "Arcadia822/agent-message-gateway";
		const line = formatSubscriptionLine(
			subscriptionRecord({ filters: [{ path: "data.repository.full_name", op: "eq", value: repo }] }),
		);
		assert.equal(line?.text, `github on data.repository.full_name=${repo} -> badge`);
		assert.ok(Array.from(line?.text ?? "").length <= SUBSCRIPTION_LINE_MAX);
		const widerRepo = `${repo}x`;
		assert.equal(Array.from(widerRepo).length, 33);
		assert.equal(
			formatSubscriptionLine(
				subscriptionRecord({ filters: [{ path: "data.repository.full_name", op: "eq", value: widerRepo }] }),
			)?.text,
			`github on data.repository.full_name=${widerRepo} -> badge`,
		);
		const channel = `session.${"01234567-89ab-cdef-0123-456789abcdef"}`;
		assert.equal(Array.from(channel).length, 44);
		assert.equal(formatSubscriptionLine(subscriptionRecord({ channel }))?.text, `github@${channel} on * -> badge`);
	});

	it("applies the 48-codepoint channel and value caps strictly", () => {
		const channel = "c".repeat(48);
		assert.equal(formatSubscriptionLine(subscriptionRecord({ channel }))?.text, `github@${channel} on * -> badge`);
		assert.equal(formatSubscriptionLine(subscriptionRecord({ channel: `${channel}c` })), null);
		const value = "v".repeat(48);
		const line = formatSubscriptionLine(subscriptionRecord({ filters: [{ path: "v", op: "eq", value }] }));
		assert.equal(line?.text, `github on v=${value} -> badge`);
		assert.equal(
			formatSubscriptionLine(
				subscriptionRecord({ filters: [{ path: "v", op: "eq", value: `${value}v` }] }),
			)?.omittedPredicates,
			1,
		);
		const emoji = "😀".repeat(46);
		const unicodeLine = formatSubscriptionLine(subscriptionRecord({ filters: [{ path: "v", op: "eq", value: emoji }] }));
		assert.equal(unicodeLine?.omittedPredicates, 0);
		assert.ok(Array.from(unicodeLine?.text ?? "").length <= SUBSCRIPTION_LINE_MAX);
		assert.equal(
			formatSubscriptionLine(
				subscriptionRecord({ filters: [{ path: "v", op: "eq", value: `${emoji}😀` }] }),
			)?.omittedPredicates,
			1,
		);
	});

	it("counts a nonempty behaviors list as an omitted policy term", () => {
		assert.equal(formatSubscriptionLine(subscriptionRecord({ behaviors: [] }))?.omittedPolicy, 0);
		const line = formatSubscriptionLine(subscriptionRecord({ behaviors: ["forward"] }));
		assert.equal(line?.text, "github on * -> badge");
		assert.equal(line?.omittedPolicy, 1);
	});

	it("omits a row whose channel cannot be rendered instead of broadening the scope", () => {
		assert.equal(formatSubscriptionLine(subscriptionRecord({ channel: "c".repeat(49) })), null);
	});

	it("omits a predicate it cannot render exactly and counts it", () => {
		const line = formatSubscriptionLine(
			subscriptionRecord({
				filters: [
					{ path: "data.status", op: "changed", value: "opened" },
					{ path: "data.body", op: "eq", value: "x".repeat(200) },
				],
			}),
		);
		assert.ok(line);
		assert.equal(line.predicatesShown, 0);
		assert.equal(line.omittedPredicates, 2);
		assert.match(line.text, /not shown/);
		assert.ok(!line.text.includes("changed"));
	});

	it("escapes control characters and tag-shaped values after quoting", () => {
		for (const value of ["a<b\nc", "a\u0085b", "a\u2028b", "a\u2029b"]) {
			const line = formatSubscriptionLine(
				subscriptionRecord({ filters: [{ path: "data.value", op: "eq", value }] }),
			);
			assert.ok(line);
			assert.equal(/[\n\r\u007f-\u009f\u2028\u2029]/u.test(line.text), false);
			assert.equal(line.text.includes("</amg-active-subscriptions>"), false);
			const encoded = line.text.slice("github on data.value=".length, -" -> badge".length);
			assert.equal(JSON.parse(encoded), value);
		}
	});

	it("bounds every line and reports how many predicates did not fit", () => {
		const filters = Array.from({ length: 12 }, (_, index) => ({
			path: `data.field_number_${index}`,
			op: "eq",
			value: `value-${index}`,
		}));
		const line = formatSubscriptionLine(subscriptionRecord({ filters }));
		assert.ok(line);
		assert.ok(Array.from(line.text).length <= SUBSCRIPTION_LINE_MAX);
		assert.equal(line.predicatesShown < filters.length, true);
		assert.equal(line.omittedPredicates, filters.length - line.predicatesShown);
	});

	it("renders the notify policy, once and an exact deadline", () => {
		const line = formatSubscriptionLine(
			subscriptionRecord({
				"enable-notify": true,
				once: true,
				deadline: "2026-11-03T09:00:00Z",
			}),
		);
		assert.ok(line);
		assert.ok(line.text.endsWith("-> notify,once,until=2026-11-03T09:00:00Z"));
	});
});

describe("AMG Subscription Context - scope, isolation and failure", () => {
	const now = Date.UTC(2026, 10, 2, 10, 0, 0);
	const request = { sessionId: "sess_a", sessionGeneration: 3, contextGeneration: 0 };
	const current = { activeSessionId: "sess_a", sessionGeneration: 3 };

	it("shows only this session's active, enabled, unexpired in-session rows", () => {
		assert.equal(isSessionSubscription(subscriptionRecord(), "sess_a", now), true);
		assert.equal(isSessionSubscription(subscriptionRecord({ mode: "new-session" }), "sess_a", now), false);
		assert.equal(isSessionSubscription(subscriptionRecord({ owner_id: "sess_b" }), "sess_a", now), false);
		assert.equal(isSessionSubscription(subscriptionRecord({ enabled: false }), "sess_a", now), false);
		assert.equal(isSessionSubscription(subscriptionRecord({ status: "cancelled" }), "sess_a", now), false);
		assert.equal(
			isSessionSubscription(subscriptionRecord({ deadline: "2026-11-02T09:00:00Z" }), "sess_a", now),
			false,
		);
	});

	it("bounds the block and keeps the full-list pointer", () => {
		const state = createInitialSubscriptionContext();
		const records = Array.from({ length: 6 }, (_, index) =>
			subscriptionRecord({
				id: `sub_${index}`,
				filters: [
					{ path: "data.repository.full_name", op: "eq", value: `owner/repo-${index}` },
					{ path: "data.action", op: "eq", value: "opened" },
				],
			}),
		);
		assert.equal(applySubscriptionList(state, request, current, records), true);
		const block = selectSubscriptionContext(state, "sess_a", 3, now);
		assert.ok(block);
		assert.ok(Array.from(block).length <= SUBSCRIPTION_BLOCK_MAX);
		assert.ok(block.split("\n").length <= SUBSCRIPTION_MAX_LINES + 3);
		assert.ok(block.includes('count="6"'));
		assert.ok(block.includes("amg_subscriptions"));
		assert.ok(block.includes("not shown"));
	});

	it("counts a row whose overlong channel cannot be rendered as an omitted subscription", () => {
		const state = createInitialSubscriptionContext();
		applySubscriptionList(state, request, current, [subscriptionRecord({ channel: "c".repeat(49) })]);
		const block = selectSubscriptionContext(state, "sess_a", 3, now);
		assert.ok(block);
		assert.ok(block.includes('shown="0"'));
		assert.equal(block.includes("on *"), false);
		assert.ok(block.includes("1 subscription"));
	});

	it("names omitted behaviors in the footer", () => {
		const state = createInitialSubscriptionContext();
		applySubscriptionList(state, request, current, [subscriptionRecord({ behaviors: ["forward"] })]);
		const block = selectSubscriptionContext(state, "sess_a", 3, now);
		assert.ok(block);
		assert.ok(block.includes("1 policy"));
	});

	it("never projects another session's rows", () => {
		const state = createInitialSubscriptionContext();
		applySubscriptionList(state, request, current, [subscriptionRecord()]);
		assert.equal(projectSubscriptionContext(state, "sess_b", 3, now), null);
		assert.equal(selectSubscriptionContext(state, "sess_b", 3, now), null);
	});

	it("drops a late response from a superseded generation", () => {
		const state = createInitialSubscriptionContext();
		const staleRequest = { sessionId: "sess_a", sessionGeneration: 2, contextGeneration: 0 };
		assert.equal(applySubscriptionList(state, staleRequest, current, [subscriptionRecord()]), false);
		assert.equal(state.records.length, 0);
		assert.equal(state.sessionId, "");
	});

	it("reports a failed refresh as unavailable, never as an empty session", () => {
		const state = createInitialSubscriptionContext();
		applySubscriptionList(state, request, current, [subscriptionRecord()]);
		assert.equal(failSubscriptionContext(state, request, current, "HTTP 500 <bad>"), true);
		const block = selectSubscriptionContext(state, "sess_a", 3, now);
		assert.ok(block);
		assert.ok(block.includes('state="unavailable"'));
		assert.ok(block.includes("amg_subscriptions"));
		assert.equal(block.includes("<bad>"), false);
	});

	it("escapes an unavailable reason exactly once", () => {
		const state = createInitialSubscriptionContext();
		assert.equal(
			failSubscriptionContext(state, request, current, 'HTTP 500 & {"error":"<bad>"}'),
			true,
		);
		const block = selectSubscriptionContext(state, "sess_a", 3, now);
		assert.ok(block);
		assert.ok(block.includes("&amp;"));
		assert.equal(block.includes("&amp;amp;"), false);
		assert.equal(block.includes("<bad>"), false);
	});

	it("shows the newest subscription first under the four-row cap", () => {
		const state = createInitialSubscriptionContext();
		const records = Array.from({ length: 5 }, (_, index) =>
			subscriptionRecord({
				id: `sub_${index}`,
				filters: [{ path: "data.pull_request.number", op: "eq", value: index + 1 }],
				created_at: `2026-11-02T09:0${index}:00Z`,
			}),
		);
		assert.equal(applySubscriptionList(state, request, current, records), true);
		const block = selectSubscriptionContext(state, "sess_a", 3, now);
		assert.ok(block);
		assert.match(block, /count="5" shown="4"/);
		assert.ok(block.includes("data.pull_request.number=5"));
		assert.equal(block.includes("data.pull_request.number=1"), false);
		assert.ok(block.includes("1 subscription"));
	});

	it("cuts an unavailable reason without splitting an escape", () => {
		const state = createInitialSubscriptionContext();
		failSubscriptionContext(state, request, current, "&".repeat(200));
		const block = selectSubscriptionContext(state, "sess_a", 3, now);
		assert.ok(block);
		assert.ok(block.includes("&amp;[truncated]"));
		assert.equal(block.includes("&am[truncated]"), false);
	});

	it("rejects a malformed listing instead of treating it as empty", () => {
		assert.equal(parseSubscriptionRecords("not json"), null);
		assert.equal(parseSubscriptionRecords({}), null);
		assert.equal(parseSubscriptionRecords([{ id: "sub_1" }]), null);
		assert.equal(parseSubscriptionRecords([subscriptionRecord()])?.length, 1);
	});
});

describe("AMG Subscription Context - context attachment", () => {
	it("appends one synthetic message and does not repeat it on a retried request", () => {
		const messages = [{ role: "user", content: "status" }];
		const attached = attachContextBlocks(messages, ["first", "second"]);
		assert.equal(attached.length, 2);
		assert.equal(messages.length, 1);
		const again = attachContextBlocks(attached, ["first", "second"]);
		assert.equal(again.length, 2);
	});

	it("does not repeat a block when a retry throttles the other block", () => {
		const messages = [{ role: "user", content: "status" }];
		const first = attachContextBlocks(messages, ["unread hint", "subscription block"]);
		assert.equal(first.length, 2);
		const retried = attachContextBlocks(first, ["subscription block"]);
		assert.equal(retried.length, 2);
		assert.equal(retried[0], messages[0]);
		assert.deepEqual(retried[1], first[1]);
	});

	it("does not attach while a tool call is pending", () => {
		const messages = [
			{ role: "user", content: "go" },
			{ role: "assistant", content: [{ type: "toolCall", id: "call_1" }] },
		];
		const attached = attachContextBlocks(messages, ["block"]);
		assert.equal(attached.length, 2);
	});
});

function subscriptionList(filtersJson: string): string {
	return `[{"id":"sub_1","mode":"in-session","owner_id":"sess_a","app":"github","enabled":true,"status":"active","filters":${filtersJson}}]`;
}

describe("AMG Subscription Context - exact numeric literals", () => {
	const now = Date.UTC(2026, 10, 2, 10, 0, 0);
	const request = { sessionId: "sess_a", sessionGeneration: 3, contextGeneration: 0 };
	const current = { activeSessionId: "sess_a", sessionGeneration: 3 };

	it("prints the stored literal of a rounded double instead of the rounded value", () => {
		const records = parseSubscriptionRecords(
			subscriptionList('[{"path":"data.n","op":"gte","value":1.0000000000000001}]'),
		);
		assert.ok(records);
		assert.equal(records.length, 1);
		const line = formatSubscriptionLine(records[0]);
		assert.equal(line?.text, "github on data.n>=1.0000000000000001 -> badge");
		assert.equal(line?.omittedPredicates, 0);
	});

	it("prints an underflowing literal instead of zero", () => {
		const records = parseSubscriptionRecords(
			subscriptionList('[{"path":"data.n","op":"gte","value":1e-400}]'),
		);
		assert.ok(records);
		const line = formatSubscriptionLine(records[0]);
		assert.equal(line?.text, "github on data.n>=1e-400 -> badge");
		assert.equal(line?.omittedPredicates, 0);
	});

	it("keeps the literal of every element of an in filter", () => {
		const records = parseSubscriptionRecords(
			subscriptionList('[{"path":"data.n","op":"in","value":[1.50,"x",3.0]}]'),
		);
		assert.ok(records);
		assert.equal(formatSubscriptionLine(records[0])?.text, "github on data.n in (1.50,x,3.0) -> badge");
	});

	it("omits a double that has no literal and is not a safe integer", () => {
		// An already-parsed record carries no source text, so a double that
		// JSON.parse could have rounded is not provably the stored value.
		const records = parseSubscriptionRecords([
			subscriptionRecord({
				filters: [
					{ path: "data.ratio", op: "gte", value: 0.1 + 0.2 },
					{ path: "data.count", op: "eq", value: 15 },
				],
			}),
		]);
		assert.ok(records);
		const line = formatSubscriptionLine(records[0]);
		assert.ok(line);
		assert.equal(line.predicatesShown, 1);
		assert.equal(line.omittedPredicates, 1);
		assert.equal(line.text.includes("0.30000000000000004"), false);
		assert.ok(line.text.includes("data.count=15"));
	});

	it("counts an unprovable number as an omitted predicate in the block", () => {
		const state = createInitialSubscriptionContext();
		applySubscriptionList(state, request, current, [
			subscriptionRecord({ filters: [{ path: "data.ratio", op: "gte", value: 1 / 3 }] }),
		]);
		const block = selectSubscriptionContext(state, "sess_a", 3, now);
		assert.ok(block);
		assert.ok(block.includes("1 predicate"));
		assert.equal(block.includes("0.3333"), false);
	});

	it("never prints a literal that does not reproduce the parsed number", () => {
		const line = formatSubscriptionLine(
			subscriptionRecord({
				filters: [{ path: "data.n", op: "eq", value: 1, valueLiteral: "1e-400" }],
			}),
		);
		assert.ok(line);
		assert.equal(line.predicatesShown, 0);
		assert.equal(line.omittedPredicates, 1);
	});
});

describe("AMG Subscription Context - concurrent refresh sharing", () => {
	const now = Date.UTC(2026, 10, 2, 10, 0, 0);
	const request = { sessionId: "sess_a", sessionGeneration: 3, contextGeneration: 0 };
	const current = { activeSessionId: "sess_a", sessionGeneration: 3 };

	function blocker(): { wait: Promise<void>; open: () => void } {
		const gate = Promise.withResolvers<void>();
		return { wait: gate.promise, open: gate.resolve };
	}

	it("joins the in-flight read for the same picture instead of aborting it", async () => {
		const refresher = new SubscriptionRefresher();
		const gate = blocker();
		let reads = 0;
		const start = async (): Promise<void> => {
			reads++;
			await gate.wait;
		};
		const first = refresher.run(request, start);
		const second = refresher.run(request, start);
		assert.equal(first.joined, false);
		assert.equal(second.joined, true);
		assert.equal(second.refresh.promise, first.refresh.promise);
		assert.equal(first.refresh.controller.signal.aborted, false);
		gate.open();
		await Promise.all([first.refresh.promise, second.refresh.promise]);
		assert.equal(reads, 1);
	});

	it("projects the newest list for both hooks instead of the previous cache", async () => {
		const refresher = new SubscriptionRefresher();
		const state = createInitialSubscriptionContext();
		applySubscriptionList(state, request, current, [subscriptionRecord({ id: "sub_s" })]);
		assert.notEqual(selectSubscriptionContext(state, "sess_a", 3, now), null);
		const gate = blocker();
		const start = async (): Promise<void> => {
			await gate.wait;
			applySubscriptionList(state, request, current, []);
		};
		const hookA = refresher.run(request, start);
		const hookB = refresher.run(request, start);
		assert.equal(hookB.joined, true);
		gate.open();
		await Promise.all([hookA.refresh.promise, hookB.refresh.promise]);
		// Both hooks project after the shared read, so neither one falls back to
		// the list that still held sub_s.
		assert.equal(selectSubscriptionContext(state, "sess_a", 3, now), null);
	});

	it("aborts the outdated read when the picture changes", async () => {
		const refresher = new SubscriptionRefresher();
		const gate = blocker();
		let aborted = false;
		const first = refresher.run(request, async signal => {
			signal.addEventListener("abort", () => {
				aborted = true;
			});
			await gate.wait;
		});
		const next = refresher.run({ ...request, contextGeneration: 1 }, async () => {});
		assert.equal(first.refresh.controller.signal.aborted, true);
		assert.equal(aborted, true);
		assert.equal(next.joined, false);
		gate.open();
		await Promise.all([first.refresh.promise, next.refresh.promise]);
	});

	it("drops the in-flight read on an explicit abort and starts a fresh one afterwards", async () => {
		const refresher = new SubscriptionRefresher();
		const gate = blocker();
		const first = refresher.run(request, async () => {
			await gate.wait;
		});
		refresher.abort("session_switch");
		assert.equal(first.refresh.controller.signal.aborted, true);
		let reads = 0;
		const second = refresher.run(request, async () => {
			reads++;
		});
		assert.equal(second.joined, false);
		assert.equal(second.refresh.promise === first.refresh.promise, false);
		gate.open();
		await Promise.all([first.refresh.promise, second.refresh.promise]);
		assert.equal(reads, 1);
	});

	it("starts a new read once the previous one settled", async () => {
		const refresher = new SubscriptionRefresher();
		let reads = 0;
		await refresher.run(request, async () => {
			reads++;
		}).refresh.promise;
		await refresher.run(request, async () => {
			reads++;
		}).refresh.promise;
		assert.equal(reads, 2);
	});
});
