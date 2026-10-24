import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
	createInitialAttentionState,
	formatUnreadHint,
	selectUnreadHint,
	canAttachUnreadContext,
	attachUnreadContext,
	parseAppsBadgeResult,
	applyBadgeResult,
	handleToolAttentionEffects,
	invalidateAttentionBadges,
	resetAttentionOnSessionChange,
	SNAPSHOT_FRESHNESS_MS,
	DISPLAY_THROTTLE_MS,
	type BadgeSnapshot,
	type AttentionState,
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

	it("attachUnreadContext returns real message union and preserves original messages non-mutatingly", () => {
		const original = [{ role: "user", content: "Status" }];
		const hint = "AMG 截至 14:00 有 2 条未读，可用 amg_apps 查看。可自行决定何时查看。";

		const attached = attachUnreadContext(original, hint);
		assert.equal(attached.length, 2);
		assert.equal(original.length, 1);

		const hintMessage = attached[1];
		assert.equal(hintMessage.role, "user");
		assert.equal(hintMessage.synthetic, true);
		assert.deepEqual(hintMessage.content, [{ type: "text", text: hint }]);
	});

	it("attachUnreadContext works with AgentMessage without index signature and mutable content block array", () => {
		type MockAgentMessage =
			| { role: "user"; content: Array<{ type: "text"; text: string }> }
			| { role: "assistant"; content: Array<{ type: "text"; text: string }> };

		const messages: MockAgentMessage[] = [
			{ role: "user", content: [{ type: "text", text: "Hello" }] },
		];

		const res = attachUnreadContext(messages, "AMG 未读提示");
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
