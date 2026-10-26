export interface AppUnreadBadge {
	readonly appId: string;
	readonly unread: number;
}

export interface BadgeSnapshot {
	readonly sessionId: string;
	readonly sessionGeneration: number;
	readonly badgeGeneration: number;
	readonly fetchedAt: number;
	readonly total: number;
	readonly apps: ReadonlyArray<AppUnreadBadge>;
}

export interface AttentionState {
	snapshot: BadgeSnapshot | null;
	badgeGeneration: number;
	lastShownAt: number | null;
}

export const CHECK_INTERVAL_MS = 60_000;
export const SNAPSHOT_FRESHNESS_MS = 120_000;
export const DISPLAY_THROTTLE_MS = 600_000;
export const BADGE_QUERY_TIMEOUT_MS = 15_000;

// normalizeGatewayUrl resolves the shared AMG_URL value into a base URL the
// extension can append gateway paths to. An operator commonly copies the
// host:port form from the `amg serve` log, which fetch() rejects without a
// scheme, so http is assumed; a value that already carries http/https is
// normalized and its trailing slashes removed. Credentials, a query or a
// fragment are not part of a gateway base URL: returning null keeps the caller
// on its previous value instead of silently rewriting what the operator wrote.
export function normalizeGatewayUrl(raw: string): string | null {
	const trimmed = raw.trim();
	if (!trimmed) {
		return null;
	}
	const candidate = /^[a-z][a-z0-9+.-]*:\/\//i.test(trimmed) ? trimmed : `http://${trimmed}`;
	try {
		const parsed = new URL(candidate);
		if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
			return null;
		}
		if (!parsed.hostname) {
			return null;
		}
		if (parsed.username || parsed.password || parsed.search || parsed.hash) {
			return null;
		}
		const path = parsed.pathname.replace(/\/+$/, "");
		return `${parsed.protocol}//${parsed.host}${path}`;
	} catch {
		return null;
	}
}

export function createInitialAttentionState(): AttentionState {
	return {
		snapshot: null,
		badgeGeneration: 0,
		lastShownAt: null,
	};
}

export function formatUnreadHint(snapshot: BadgeSnapshot): string {
	const d = new Date(snapshot.fetchedAt);
	const hh = String(d.getHours()).padStart(2, "0");
	const mm = String(d.getMinutes()).padStart(2, "0");
	return `AMG 截至 ${hh}:${mm} 有 ${snapshot.total} 条未读，可用 amg_apps 查看。可自行决定何时查看。`;
}

export function selectUnreadHint(state: AttentionState, now: number): string | null {
	if (!state.snapshot || state.snapshot.total <= 0) {
		return null;
	}
	if (state.snapshot.badgeGeneration !== state.badgeGeneration) {
		return null;
	}
	const age = now - state.snapshot.fetchedAt;
	if (age < 0 || age > SNAPSHOT_FRESHNESS_MS) {
		return null;
	}
	if (state.lastShownAt !== null && now - state.lastShownAt < DISPLAY_THROTTLE_MS) {
		return null;
	}
	state.lastShownAt = now;
	return formatUnreadHint(state.snapshot);
}

export interface TextContentBlock {
	type: "text";
	text: string;
}

export interface UnreadHintUserMessage {
	role: "user";
	content: TextContentBlock[];
	timestamp: number;
	synthetic: true;
}

export function canAttachUnreadContext<T extends { role: string; content?: unknown }>(
	messages: readonly T[],
): boolean {
	if (messages.length === 0) {
		return true;
	}
	const lastMsg = messages[messages.length - 1];
	if (!lastMsg) {
		return false;
	}
	if (lastMsg.role === "assistant" || lastMsg.role === "toolResult" || lastMsg.role === "tool") {
		return false;
	}
	let pendingToolCalls = 0;
	for (const msg of messages) {
		if (msg.role === "assistant" && Array.isArray(msg.content)) {
			for (const block of msg.content) {
				if (
					block &&
					typeof block === "object" &&
					"type" in block &&
					(block.type === "toolCall" || block.type === "tool_use")
				) {
					pendingToolCalls++;
				}
			}
		} else if ((msg.role === "toolResult" || msg.role === "tool") && pendingToolCalls > 0) {
			pendingToolCalls--;
		}
	}
	return pendingToolCalls === 0;
}

export function attachUnreadContext<T extends { role: string; content?: unknown }>(
	messages: readonly T[],
	hint: string,
): Array<T | UnreadHintUserMessage> {
	if (!canAttachUnreadContext(messages)) {
		return [...messages];
	}
	const hintMsg: UnreadHintUserMessage = {
		role: "user",
		content: [{ type: "text", text: hint }],
		timestamp: Date.now(),
		synthetic: true,
	};
	return [...messages, hintMsg];
}

export function parseAppsBadgeResult(data: unknown): { total: number; apps: AppUnreadBadge[] } | null {
	let raw = data;
	if (typeof raw === "string") {
		try {
			raw = JSON.parse(raw);
		} catch {
			return null;
		}
	}
	if (!Array.isArray(raw)) {
		return null;
	}
	let total = 0;
	const apps: AppUnreadBadge[] = [];
	for (const item of raw) {
		if (!item || typeof item !== "object") {
			return null;
		}
		if (!("app" in item) || !item.app || typeof item.app !== "object" || !("id" in item.app)) {
			return null;
		}
		const rawAppId = item.app.id;
		if (typeof rawAppId !== "string" || !rawAppId) {
			return null;
		}
		const appId = rawAppId;

		let unread = 0;
		if ("unread_count" in item) {
			const count = item.unread_count;
			if (typeof count !== "number" || !Number.isSafeInteger(count) || count < 0) {
				return null;
			}
			unread = count;
		}
		apps.push({ appId, unread });
		total += unread;
	}
	if (!Number.isSafeInteger(total) || total < 0) {
		return null;
	}
	return { total, apps };
}

export function invalidateAttentionBadges(state: AttentionState): void {
	state.snapshot = null;
	state.badgeGeneration++;
}

export function resetAttentionOnSessionChange(state: AttentionState): void {
	state.snapshot = null;
	state.badgeGeneration++;
	state.lastShownAt = null;
}

export function canApplyBadgeResponse(
	state: AttentionState,
	request: {
		sessionId: string;
		sessionGeneration: number;
		badgeGeneration: number;
	},
	current: {
		activeSessionId: string;
		sessionGeneration: number;
		aborted?: boolean;
	},
): boolean {
	if (current.aborted) {
		return false;
	}
	if (request.sessionId !== current.activeSessionId) {
		return false;
	}
	if (request.sessionGeneration !== current.sessionGeneration) {
		return false;
	}
	if (request.badgeGeneration !== state.badgeGeneration) {
		return false;
	}
	return true;
}

export function applyBadgeResult(
	state: AttentionState,
	request: {
		sessionId: string;
		sessionGeneration: number;
		badgeGeneration: number;
	},
	current: {
		activeSessionId: string;
		sessionGeneration: number;
		aborted?: boolean;
	},
	parsed: { total: number; apps: AppUnreadBadge[] } | null,
	now: number,
): boolean {
	if (!canApplyBadgeResponse(state, request, current)) {
		return false;
	}
	if (!parsed) {
		state.snapshot = null;
		state.badgeGeneration++;
		return false;
	}
	state.snapshot = {
		sessionId: request.sessionId,
		sessionGeneration: request.sessionGeneration,
		badgeGeneration: request.badgeGeneration,
		fetchedAt: now,
		total: parsed.total,
		apps: parsed.apps,
	};
	return true;
}

export function handleToolAttentionEffects(
	state: AttentionState,
	toolName: string,
	params: unknown,
	callGen: number,
	currentGen: number,
	callSessionId: string,
	currentSessionId: string,
): { shouldRefreshBadges: boolean } {
	if (callGen !== currentGen || callSessionId !== currentSessionId) {
		return { shouldRefreshBadges: false };
	}

	if (toolName === "amg_open") {
		invalidateAttentionBadges(state);
		return { shouldRefreshBadges: true };
	}

	if (toolName === "amg_clear") {
		const isBadges =
			params &&
			typeof params === "object" &&
			"target" in params &&
			params.target === "badges";
		if (isBadges) {
			invalidateAttentionBadges(state);
			return { shouldRefreshBadges: true };
		}
	}

	return { shouldRefreshBadges: false };
}

export interface LocalCapabilitiesReport {
	readonly query: string;
	readonly hint: string;
	readonly notification: string;
}

export function buildLocalCapabilitiesReport(
	hasContextHook: boolean,
	hasNotificationPoll: boolean,
): LocalCapabilitiesReport {
	return {
		query: "active (amg_apps and tool discovery available)",
		hint: hasContextHook
			? "active (context hook attached, 60s background check, 120s freshness, 10m throttle)"
			: "unsupported",
		notification: hasNotificationPoll
			? "active (background amg_wait long-poll listening, followUp delivery)"
			: "inactive",
	};
}

export function formatCapabilitiesExplanation(report: LocalCapabilitiesReport): string {
	return `AMG 本地接入能力：\n- 查询 (query): ${report.query}\n- 弱提示 (hint): ${report.hint}\n- 通知 (notification): ${report.notification}`;
}
