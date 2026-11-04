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
	notificationDelivery: "aside" | "followUp" | null,
): LocalCapabilitiesReport {
	return {
		query: "active (amg_apps and tool discovery available)",
		hint: hasContextHook
			? "active (context hook attached, 60s background check, 120s freshness, 10m throttle)"
			: "unsupported",
		// The stream is an endpoint the process holds, not a poll, and the delivery
		// class is the harness's own: naming the one in use keeps the report honest
		// across harnesses whose sendMessage options differ.
		notification:
			notificationDelivery === null
				? "inactive"
				: `active (endpoint stream attached, ${notificationDelivery} injection)`,
	};
}

export function formatCapabilitiesExplanation(report: LocalCapabilitiesReport): string {
	return `AMG 本地接入能力：\n- 查询 (query): ${report.query}\n- 弱提示 (hint): ${report.hint}\n- 通知 (notification): ${report.notification}`;
}

// ---------------------------------------------------------------------------
// Active subscription context
//
// The expression is a projection of the stored record and nothing else: the App,
// the channel, each filter's own path/operator/value, and the notify policy. A
// nonempty behaviors list and any delivery policy are counted as omitted rather
// than printed: they describe execution, not a rule the line can state. No
// predicate is synthesized, no lifecycle state is inferred, and no shortened
// token is presented as something that can be called. `amg_subscriptions` stays
// the authoritative list of ids, complete filters and delivery policy; the block
// only points at it.
//
// A rendered line is one physical line and at most SUBSCRIPTION_LINE_MAX
// codepoints. Values are escaped before the bound is applied, so a newline, a
// control character or a tag-shaped payload can never break the line or close
// the block. A predicate that cannot be rendered exactly is omitted and counted:
// a shortened value would be a different predicate, and an ellipsis would invite
// the reader to treat it as a routable value. For the same reason a channel that
// does not render exactly omits the whole row instead of widening the printed
// scope to every channel of that App.
// ---------------------------------------------------------------------------

export interface Condition {
	readonly path: string;
	readonly op: string;
	readonly value: unknown;
	// Exact JSON source text of `value`, kept only when the record was parsed
	// from text. A double cannot carry the literal it came from, so rendering
	// `String(value)` would state a different predicate for a rounded
	// (`1.0000000000000001`) or underflowed (`1e-400`) number. For an `in`
	// filter this holds one entry per element of the array, null where the
	// element is not a number with a surviving literal.
	readonly valueLiteral?: string | ReadonlyArray<string | null>;
}

export interface SubscriptionRecord {
	readonly id: string;
	readonly mode: string;
	readonly owner_id: string;
	readonly app: string;
	readonly channel?: string;
	readonly filters?: ReadonlyArray<Condition>;
	readonly behaviors?: ReadonlyArray<string>;
	readonly "enable-notify"?: boolean;
	readonly once?: boolean;
	readonly deadline?: string;
	readonly enabled?: boolean;
	readonly status?: string;
	readonly created_at?: string;
	readonly "delivery-policy"?: unknown;
}

export interface SubscriptionLine {
	readonly id: string;
	readonly text: string;
	readonly predicatesShown: number;
	readonly omittedPredicates: number;
	readonly omittedPolicy: number;
}

export interface SubscriptionContext {
	readonly sessionId: string;
	readonly sessionGeneration: number;
	readonly total: number;
	readonly lines: ReadonlyArray<SubscriptionLine>;
	readonly omittedSubscriptions: number;
	readonly omittedPredicates: number;
	readonly omittedPolicy: number;
	readonly deliveryPolicyOmitted: boolean;
}

export interface SubscriptionContextState {
	sessionId: string;
	sessionGeneration: number;
	records: SubscriptionRecord[];
	contextGeneration: number;
	lastError: string | null;
}

export const SUBSCRIPTION_LINE_MAX = 80;
export const SUBSCRIPTION_PATH_MAX = 32;
export const SUBSCRIPTION_APP_MAX = 24;
export const SUBSCRIPTION_CHANNEL_MAX = 48;
export const SUBSCRIPTION_VALUE_MAX = 48;
export const SUBSCRIPTION_MAX_LINES = 4;
export const SUBSCRIPTION_BLOCK_MAX = 640;

// A context turn reads the stored rows back within this bound, so a slow
// gateway delays the provider request by at most this long; the next eligible
// turn reads them again.
export const SUBSCRIPTION_CONTEXT_REFRESH_TIMEOUT_MS = 2_000;

const BARE_VALUE_RE = /^[A-Za-z0-9_.:/@+-]+$/;
const JSON_NUMBER_RE = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;
const FIELD_PATH_RE = /^[A-Za-z0-9_.\[\]-]+$/;
const APP_TOKEN_RE = /^[A-Za-z0-9_.:-]+$/;

function codepointLength(text: string): number {
	return Array.from(text).length;
}

// jsonQuote keeps a string value a JSON string while making the payload unable
// to close the surrounding block: angle brackets and ampersands become escapes
// inside the quoted value, so a stored filter can never inject markup.
function jsonQuote(value: string): string {
	const quoted = JSON.stringify(value) ?? '""';
	return quoted.replace(/[<>&\u007f-\u009f\u2028\u2029]/g, ch => `\\u${ch.charCodeAt(0).toString(16).padStart(4, "0")}`);
}

function encodeText(value: string, max: number): string | null {
	const text =
		BARE_VALUE_RE.test(value) && !/^(?:true|false|null)$/.test(value) && !JSON_NUMBER_RE.test(value)
			? value
			: jsonQuote(value);
	return codepointLength(text) <= max ? text : null;
}

function encodeValue(value: unknown, literal?: string | null): string | null {
	switch (typeof value) {
		case "string":
			return encodeText(value, SUBSCRIPTION_VALUE_MAX);
		case "number": {
			if (!Number.isFinite(value)) {
				return null;
			}
			// A stored literal is the only exact rendering of a number JSON.parse
			// rounded or underflowed. It is still checked against the value it was
			// parsed into, so a literal that does not reproduce this number is never
			// printed.
			if (typeof literal === "string") {
				if (!JSON_NUMBER_RE.test(literal) || Number(literal) !== value) {
					return null;
				}
				return codepointLength(literal) <= SUBSCRIPTION_VALUE_MAX ? literal : null;
			}
			// Without a literal, only a safe integer is provably the value the
			// subscription contains; any other double is omitted instead of printed
			// as an approximation.
			if (!Number.isSafeInteger(value)) {
				return null;
			}
			const text = String(value);
			return codepointLength(text) <= SUBSCRIPTION_VALUE_MAX ? text : null;
		}
		case "boolean":
			return value ? "true" : "false";
		default:
			return value === null ? "null" : null;
	}
}

// renderFieldPath keeps the stored dotted path verbatim. The envelope prefix is
// never stripped blindly: `type` and `data.type` are different fields, and only
// the record's own path says which one the subscription uses.
function renderFieldPath(path: string): string | null {
	if (!path || !FIELD_PATH_RE.test(path)) {
		return null;
	}
	return codepointLength(path) <= SUBSCRIPTION_PATH_MAX ? path : null;
}

function renderCondition(condition: Condition): string | null {
	if (!condition || typeof condition !== "object") {
		return null;
	}
	const path = typeof condition.path === "string" ? renderFieldPath(condition.path) : null;
	if (path === null) {
		return null;
	}
	switch (condition.op) {
		case "eq":
		case "gte":
		case "lte":
		case "prefix": {
			const literal = typeof condition.valueLiteral === "string" ? condition.valueLiteral : null;
			const value = encodeValue(condition.value, literal);
			if (value === null) {
				return null;
			}
			const glyph = condition.op === "eq" ? "=" : condition.op === "gte" ? ">=" : condition.op === "lte" ? "<=" : "^=";
			return `${path}${glyph}${value}`;
		}
		case "exists":
			if (typeof condition.value !== "boolean") {
				return null;
			}
			return condition.value ? `${path} exists` : `${path} !exists`;
		case "in": {
			if (!Array.isArray(condition.value)) {
				return null;
			}
			const literals: ReadonlyArray<string | null> | null =
				typeof condition.valueLiteral === "string" ? null : condition.valueLiteral ?? null;
			const items: string[] = [];
			for (let index = 0; index < condition.value.length; index++) {
				const literal = literals?.[index] ?? null;
				const value = encodeValue(condition.value[index], literal);
				if (value === null) {
					// One unrenderable element makes the whole predicate different; omitting
					// the predicate is the only exact choice.
					return null;
				}
				items.push(value);
			}
			return `${path} in (${items.join(",")})`;
		}
		default:
			return null;
	}
}

// formatSubscriptionLine renders one stored subscription as one exact, bounded
// line. All filters are ANDed by the gateway; the caller states that once for
// the block, so the line joins predicates with a space instead of spending its
// budget on a separator. Filters that do not fit or cannot be rendered exactly
// are counted, never shortened.
export function formatSubscriptionLine(record: SubscriptionRecord): SubscriptionLine | null {
	if (typeof record.app !== "string" || !APP_TOKEN_RE.test(record.app)) {
		return null;
	}
	if (codepointLength(record.app) > SUBSCRIPTION_APP_MAX) {
		return null;
	}
	let scope = record.app;
	let omittedPolicy = 0;
	if (typeof record.channel === "string" && record.channel !== "") {
		const channel = encodeText(record.channel, SUBSCRIPTION_CHANNEL_MAX);
		if (channel === null) {
			// Printing the bare App would widen the predicate to every channel.
			return null;
		}
		scope = `${record.app}@${channel}`;
	}
	if (Array.isArray(record.behaviors) && record.behaviors.length > 0) {
		omittedPolicy++;
	}
	const policyTerms = [record["enable-notify"] === true ? "notify" : "badge"];
	if (record.once === true) {
		policyTerms.push("once");
	}
	if (typeof record.deadline === "string" && record.deadline !== "") {
		const deadline = encodeText(record.deadline, SUBSCRIPTION_VALUE_MAX);
		if (deadline === null) {
			omittedPolicy++;
		} else {
			policyTerms.push(`until=${deadline}`);
		}
	}
	const policy = policyTerms.join(",");
	const filters = Array.isArray(record.filters) ? record.filters : [];
	if (filters.length === 0) {
		// An empty filter list matches every event of the App; `*` states that
		// instead of leaving the reader to interpret an empty `where`.
		const text = `${scope} on * -> ${policy}`;
		if (codepointLength(text) > SUBSCRIPTION_LINE_MAX) {
			return null;
		}
		return { id: record.id, text, predicatesShown: 0, omittedPredicates: 0, omittedPolicy };
	}
	const rendered: string[] = [];
	for (const condition of filters) {
		const token = renderCondition(condition);
		if (token !== null) {
			rendered.push(token);
		}
	}
	let omittedPredicates = filters.length - rendered.length;
	let omitted = omittedPredicates + omittedPolicy;
	for (let attempt = 0; attempt < 4; attempt++) {
		const reserve = omitted > 0 ? codepointLength(` (+${omitted})`) : 0;
		const budget = SUBSCRIPTION_LINE_MAX - reserve;
		const shown: string[] = [];
		let text = `${scope} on`;
		for (const token of rendered) {
			const candidate = `${text} ${token}`;
			if (codepointLength(candidate) + codepointLength(` -> ${policy}`) > budget) {
				break;
			}
			text = candidate;
			shown.push(token);
		}
		if (shown.length === 0) {
			// Nothing fits. Say how many predicates the line hides instead of printing
			// `on` with no predicate, which would read as an unfiltered subscription.
			const text = `${scope} on (+${filters.length + omittedPolicy} not shown) -> ${policy}`;
			if (codepointLength(text) > SUBSCRIPTION_LINE_MAX) {
				return null;
			}
			return { id: record.id, text, predicatesShown: 0, omittedPredicates: filters.length, omittedPolicy };
		}
		const nextOmitted = filters.length - shown.length + omittedPolicy;
		if (nextOmitted === omitted) {
			const suffix = omitted > 0 ? ` (+${omitted})` : "";
			const text = `${scope} on ${shown.join(" ")} -> ${policy}${suffix}`;
			if (codepointLength(text) > SUBSCRIPTION_LINE_MAX) {
				return null;
			}
			return {
				id: record.id,
				text,
				predicatesShown: shown.length,
				omittedPredicates: filters.length - shown.length,
				omittedPolicy,
			};
		}
		omitted = nextOmitted;
	}
	return null;
}

// isSessionSubscription is the display scope: an in-session row owned by this
// session, still active, enabled, and not past its own deadline. It does not
// claim the App itself is enabled: the record does not carry that fact, so the
// projection never says "effective".
export function isSessionSubscription(record: SubscriptionRecord, sessionId: string, now: number): boolean {
	if (record.mode !== "in-session" || record.owner_id !== sessionId) {
		return false;
	}
	if (record.enabled !== true || record.status !== "active") {
		return false;
	}
	if (typeof record.deadline === "string" && record.deadline !== "") {
		const deadline = Date.parse(record.deadline);
		if (!Number.isFinite(deadline) || deadline <= now) {
			return false;
		}
	}
	return true;
}

// A parsed double no longer carries the text it was written as. When the
// runtime hands the JSON.parse reviver the source of the node it just parsed
// (ECMAScript 2025 `context.source`), that text is kept per holder object and
// key, so a predicate can be printed exactly instead of being reconstructed
// from a rounded or underflowed value. A runtime without it simply keeps no
// literals, and encodeValue falls back to the conservative rule.
type NumberLiteralTable = WeakMap<object, Map<string, string>>;

function parseWithNumberLiterals(text: string): { value: unknown; literals: NumberLiteralTable } | null {
	const literals: NumberLiteralTable = new WeakMap();
	try {
		const value = JSON.parse(text, function (this: unknown, key: string, node: unknown, context?: { source?: string }) {
			if (typeof node === "number" && typeof context?.source === "string") {
				const holder = this;
				if (typeof holder === "object" && holder !== null) {
					let keys = literals.get(holder);
					if (keys === undefined) {
						keys = new Map();
						literals.set(holder, keys);
					}
					keys.set(key, context.source);
				}
			}
			return node;
		});
		return { value, literals };
	} catch {
		return null;
	}
}

// withNumberLiteral copies a condition only when its own holder kept a literal
// for the value, or for one of the elements of an `in` array.
function withNumberLiteral(condition: Condition, literals: NumberLiteralTable): Condition {
	if (!condition || typeof condition !== "object") {
		return condition;
	}
	if (typeof condition.value === "number") {
		const literal = literals.get(condition)?.get("value");
		return typeof literal === "string" ? { ...condition, valueLiteral: literal } : condition;
	}
	if (Array.isArray(condition.value)) {
		const values = condition.value;
		const keys = literals.get(values);
		if (keys === undefined) {
			return condition;
		}
		const items: Array<string | null> = [];
		let found = false;
		for (let index = 0; index < values.length; index++) {
			const literal = keys.get(String(index));
			if (typeof literal === "string") {
				found = true;
				items.push(literal);
			} else {
				items.push(null);
			}
		}
		return found ? { ...condition, valueLiteral: items } : condition;
	}
	return condition;
}

export function parseSubscriptionRecords(data: unknown): SubscriptionRecord[] | null {
	let raw = data;
	let literals: NumberLiteralTable | null = null;
	if (typeof raw === "string") {
		const parsed = parseWithNumberLiterals(raw);
		if (parsed === null) {
			return null;
		}
		raw = parsed.value;
		literals = parsed.literals;
	}
	if (!Array.isArray(raw)) {
		return null;
	}
	const records: SubscriptionRecord[] = [];
	for (const item of raw) {
		if (!isSubscriptionRecord(item)) {
			return null;
		}
		if (literals === null || !Array.isArray(item.filters)) {
			records.push(item);
			continue;
		}
		const table = literals;
		records.push({
			...item,
			filters: item.filters.map(condition => withNumberLiteral(condition, table)),
		});
	}
	return records;
}

export function isSubscriptionRecord(value: unknown): value is SubscriptionRecord {
	if (!value || typeof value !== "object") {
		return false;
	}
	const record = value as Record<string, unknown>;
	if (typeof record.id !== "string" || record.id === "") {
		return false;
	}
	if (typeof record.mode !== "string" || typeof record.owner_id !== "string" || typeof record.app !== "string") {
		return false;
	}
	if (record.filters !== undefined && !Array.isArray(record.filters)) {
		return false;
	}
	if (record.behaviors !== undefined && !Array.isArray(record.behaviors)) {
		return false;
	}
	return true;
}

export function createInitialSubscriptionContext(): SubscriptionContextState {
	return {
		sessionId: "",
		sessionGeneration: 0,
		records: [],
		contextGeneration: 0,
		lastError: null,
	};
}

export function resetSubscriptionContextOnSessionChange(state: SubscriptionContextState): void {
	state.sessionId = "";
	state.sessionGeneration = 0;
	state.records = [];
	state.contextGeneration++;
	state.lastError = null;
}

export function canApplySubscriptionResponse(
	state: SubscriptionContextState,
	request: { sessionId: string; sessionGeneration: number; contextGeneration: number },
	current: { activeSessionId: string; sessionGeneration: number; aborted?: boolean },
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
	if (request.contextGeneration !== state.contextGeneration) {
		return false;
	}
	return true;
}

export function applySubscriptionList(
	state: SubscriptionContextState,
	request: { sessionId: string; sessionGeneration: number; contextGeneration: number },
	current: { activeSessionId: string; sessionGeneration: number; aborted?: boolean },
	records: ReadonlyArray<SubscriptionRecord>,
): boolean {
	if (!canApplySubscriptionResponse(state, request, current)) {
		return false;
	}
	state.sessionId = request.sessionId;
	state.sessionGeneration = request.sessionGeneration;
	state.records = records.filter(isSubscriptionRecord).map(record => ({ ...record }));
	state.lastError = null;
	return true;
}

// failSubscriptionContext clears the projection instead of leaving a stale list
// in place. An error is reported as unavailable, never as an empty session.
export function failSubscriptionContext(
	state: SubscriptionContextState,
	request: { sessionId: string; sessionGeneration: number; contextGeneration: number },
	current: { activeSessionId: string; sessionGeneration: number; aborted?: boolean },
	reason: string,
): boolean {
	if (!canApplySubscriptionResponse(state, request, current)) {
		return false;
	}
	state.sessionId = request.sessionId;
	state.sessionGeneration = request.sessionGeneration;
	state.records = [];
	state.contextGeneration++;
	// Keep the reason raw: it is flattened, bounded and escaped exactly once when
	// the unavailable block is rendered.
	state.lastError = reason.trim() === "" ? "unknown error" : reason;
	return true;
}

// A subscription read describes one exact picture: this session, this session
// generation and this context generation. Two context hooks asking for the same
// picture must share one request instead of aborting each other: a superseded
// hook would otherwise return while its replacement is still in flight and
// project whatever list the shared state held before, which can name
// subscriptions the newest read no longer returns. A read for a different
// picture, or an explicit abort on switch/shutdown, still cancels the outdated
// request; its result is then dropped by the generation guards.
export interface SubscriptionRefreshRequest {
	readonly sessionId: string;
	readonly sessionGeneration: number;
	readonly contextGeneration: number;
}

export interface SubscriptionRefresh {
	readonly key: string;
	readonly controller: AbortController;
	readonly promise: Promise<void>;
}

export interface SubscriptionRefreshJoin {
	readonly refresh: SubscriptionRefresh;
	/** True when this call joined a read already in flight for the same picture. */
	readonly joined: boolean;
}

export class SubscriptionRefresher {
	private current: SubscriptionRefresh | null = null;

	run(request: SubscriptionRefreshRequest, start: (signal: AbortSignal) => Promise<void>): SubscriptionRefreshJoin {
		const key = `${request.sessionId}\u0000${request.sessionGeneration}\u0000${request.contextGeneration}`;
		if (this.current !== null && this.current.key === key) {
			return { refresh: this.current, joined: true };
		}
		this.abort("superseded");
		const controller = new AbortController();
		const refresh: { key: string; controller: AbortController; promise: Promise<void> } = {
			key,
			controller,
			promise: Promise.resolve(),
		};
		this.current = refresh;
		refresh.promise = (async () => {
			try {
				await start(controller.signal);
			} catch {
				// A read that throws has nothing left to apply; the shared state
				// already reports the failure the caller could observe.
			} finally {
				if (this.current === refresh) {
					this.current = null;
				}
			}
		})();
		return { refresh, joined: false };
	}

	abort(reason: string): void {
		const current = this.current;
		this.current = null;
		current?.controller.abort(reason);
	}
}

// newestSubscriptionFirst puts the row the session just created at the front, so
// the line cap cannot hide it. Equal or unparsable creation times fall back to
// the id order, which is deterministic regardless of the gateway's row order.
function newestSubscriptionFirst(a: SubscriptionRecord, b: SubscriptionRecord): number {
	const aCreated = typeof a.created_at === "string" ? Date.parse(a.created_at) : Number.NaN;
	const bCreated = typeof b.created_at === "string" ? Date.parse(b.created_at) : Number.NaN;
	const aSorted = Number.isFinite(aCreated);
	const bSorted = Number.isFinite(bCreated);
	if (aSorted && bSorted && aCreated !== bCreated) {
		return bCreated - aCreated;
	}
	if (aSorted !== bSorted) {
		return aSorted ? -1 : 1;
	}
	return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

export function projectSubscriptionContext(
	state: SubscriptionContextState,
	sessionId: string,
	sessionGeneration: number,
	now: number,
): SubscriptionContext | null {
	if (state.sessionId !== sessionId || state.sessionGeneration !== sessionGeneration) {
		return null;
	}
	const owned = state.records
		.filter(record => isSessionSubscription(record, sessionId, now))
		.sort(newestSubscriptionFirst);
	const lines: SubscriptionLine[] = [];
	let omittedSubscriptions = 0;
	let omittedPredicates = 0;
	let omittedPolicy = 0;
	let deliveryPolicyOmitted = false;
	for (const record of owned) {
		if (lines.length >= SUBSCRIPTION_MAX_LINES) {
			omittedSubscriptions++;
			continue;
		}
		const line = formatSubscriptionLine(record);
		if (line === null) {
			omittedSubscriptions++;
			continue;
		}
		lines.push(line);
		omittedPredicates += line.omittedPredicates;
		omittedPolicy += line.omittedPolicy;
		if (record["delivery-policy"] !== undefined && record["delivery-policy"] !== null) {
			deliveryPolicyOmitted = true;
		}
	}
	return {
		sessionId,
		sessionGeneration,
		total: owned.length,
		lines,
		omittedSubscriptions,
		omittedPredicates,
		omittedPolicy,
		deliveryPolicyOmitted,
	};
}

function escapeInline(text: string): string {
	return text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

// boundInline flattens arbitrary text (an HTTP error, a server message) into one
// inert line of at most `max` codepoints. It cuts the raw text before escaping,
// so a cutoff can never leave half of an entity behind. It is used only for
// diagnostics, never for a filter value.
function boundInline(text: string, max: number): string {
	const flat = text.replace(/[\u0000-\u001f\u007f-\u009f\u2028\u2029]+/g, " ").replace(/\s+/g, " ").trim();
	const escaped = escapeInline(flat);
	if (codepointLength(escaped) <= max) {
		return escaped;
	}
	const suffix = "[truncated]";
	const budget = Math.max(0, max - codepointLength(suffix));
	const chars = Array.from(flat);
	let end = Math.min(chars.length, budget);
	while (end > 0 && codepointLength(escapeInline(chars.slice(0, end).join(""))) > budget) {
		end--;
	}
	return `${escapeInline(chars.slice(0, end).join(""))}${suffix}`;
}

export function formatSubscriptionContext(context: SubscriptionContext): string | null {
	if (context.total === 0) {
		return null;
	}
	let lines = [...context.lines];
	let omittedSubscriptions = context.omittedSubscriptions;
	let omittedPredicates = context.omittedPredicates;
	let omittedPolicy = context.omittedPolicy;
	const build = (): string => {
		const attributes = [`count="${context.total}"`, `shown="${lines.length}"`];
		if (lines.some(line => line.predicatesShown > 1)) {
			attributes.push(`match="all"`);
		}
		attributes.push(`full="amg_subscriptions"`);
		const body = lines.map(line => line.text);
		const notes: string[] = [];
		if (omittedSubscriptions > 0) {
			notes.push(`${omittedSubscriptions} subscription${omittedSubscriptions === 1 ? "" : "s"}`);
		}
		if (omittedPredicates > 0) {
			notes.push(`${omittedPredicates} predicate${omittedPredicates === 1 ? "" : "s"}`);
		}
		if (omittedPolicy > 0) {
			notes.push(`${omittedPolicy} policy`);
		}
		if (context.deliveryPolicyOmitted) {
			notes.push("delivery policy");
		}
		if (notes.length > 0) {
			body.push(`(not shown: ${notes.join(", ")}; full data: amg_subscriptions)`);
		}
		return `<amg-active-subscriptions ${attributes.join(" ")}>\n${body.join("\n")}\n</amg-active-subscriptions>`;
	};
	let text = build();
	while (codepointLength(text) > SUBSCRIPTION_BLOCK_MAX && lines.length > 1) {
		// Dropping a line is an omission like any other: the line's shown
		// predicates and its displayed policy terms become counted omissions
		// instead of disappearing from the record.
		const dropped = lines[lines.length - 1];
		omittedPredicates += dropped.predicatesShown;
		omittedPolicy += 1 + dropped.omittedPolicy;
		lines = lines.slice(0, -1);
		omittedSubscriptions++;
		text = build();
	}
	return codepointLength(text) <= SUBSCRIPTION_BLOCK_MAX ? text : null;
}

export function formatSubscriptionUnavailable(reason: string): string {
	return `<amg-active-subscriptions state="unavailable" full="amg_subscriptions">the subscription list could not be refreshed (${boundInline(reason, 160)}); read the current rows with amg_subscriptions.</amg-active-subscriptions>`;
}

export function selectSubscriptionContext(
	state: SubscriptionContextState,
	sessionId: string,
	sessionGeneration: number,
	now: number,
): string | null {
	if (state.lastError !== null && state.sessionId === sessionId) {
		return formatSubscriptionUnavailable(state.lastError);
	}
	if (!sessionId) {
		return null;
	}
	const context = projectSubscriptionContext(state, sessionId, sessionGeneration, now);
	if (!context || context.total === 0) {
		return null;
	}
	return formatSubscriptionContext(context);
}

export function attachContextBlocks<T extends { role: string; content?: unknown }>(
	messages: readonly T[],
	blocks: readonly string[],
): Array<T | UnreadHintUserMessage> {
	if (!canAttachUnreadContext(messages)) {
		return [...messages];
	}
	let pending = blocks.filter(block => block.trim() !== "");
	if (pending.length === 0) {
		return [...messages];
	}
	// A retried provider request carries the message a previous attempt appended.
	// Drop only the blocks already present in it: the unread hint may have been
	// throttled on the retry, so the whole joined text is not a stable key.
	const tail = messages[messages.length - 1] as unknown as Partial<UnreadHintUserMessage> | undefined;
	let tailText: string | null = null;
	if (tail && tail.synthetic === true && Array.isArray(tail.content) && tail.content.length === 1) {
		const only = tail.content[0];
		if (only?.type === "text") {
			tailText = only.text;
		}
	}
	if (tailText !== null) {
		pending = pending.filter(block => !tailText.includes(block));
		if (pending.length === 0) {
			return [...messages];
		}
	}
	const blockMessage: UnreadHintUserMessage = {
		role: "user",
		content: [{ type: "text", text: pending.join("\n\n") }],
		timestamp: Date.now(),
		synthetic: true,
	};
	return [...messages, blockMessage];
}
