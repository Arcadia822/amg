/**
 * AMG Extension for Pi (@earendil-works/pi-coding-agent)
 *
 * Dedicated Pi extension with zero OMP runtime imports:
 * 1. Registration: on `session_start`, capture the authoritative session UUID via
 *    ctx.sessionManager.getSessionId() and POST /api/v1/sessions carrying the launch
 *    context: `owner_id` (stable Agent identity from AMG_AGENT_ID when present),
 *    `launch_settings` (inherited harness/workspace, plus runtime from AMG_RUNTIME_ID
 *    when the process runs under a registered Runtime) and `launch_bound: true`.
 * 2. Termination: on `session_shutdown`, POST /api/v1/sessions/{id}/end and stop the
 *    endpoint. A dropped stream is a disconnect, never an end.
 * 3. Tools: fetch the tool definitions from GET /api/v1/tool-schemas — the single
 *    definition source — strip the bound harness/workspace (and runtime, when the
 *    process runs under AMG_RUNTIME_ID) out of amg_subscribe's new-session-setup,
 *    register them with Type.Unsafe, and proxy calls unchanged to
 *    POST /api/v1/tools/{name}. Unreachable, non-OK, malformed or empty discovery
 *    fails initialization instead of falling back to a local spec set. The surface
 *    stays dynamic: a tool the gateway adds (an Inbox create tool, the Runtime
 *    directory) is registered without a local change.
 * 4. Credential: every request — registration, session end, tool calls and the
 *    notification endpoint — carries the standard `Authorization: Bearer` value
 *    read from AMG_TOKEN_FILE. With no configured credential, the token returned by
 *    an Inbox creation result is adopted privately in memory for later calls and the
 *    endpoint is reattached so it uses it. The token never becomes a business tool
 *    argument, never replaces a configured credential, and an unreadable configured
 *    file fails the request closed instead of falling back to another identity.
 * 5. Notify injection: `GET /api/v1/sessions/{id}/endpoint` is the session's
 *    notification path — one persistent SSE stream this process holds, not a poll.
 *    The gateway writes a ready frame, then one `notification` frame per live
 *    signal, and a keepalive comment every 15 s; the stream is a live signal, so a
 *    reconnect never replays what it missed (the durable notification rows stay
 *    readable through the tools). Each injected message carries the event's own
 *    summary (title/body) plus its Event ID, and is sent into the live session with
 *    pi.sendMessage(..., { deliverAs: "followUp", triggerTurn: true }): an idle
 *    session starts a turn, a busy session queues the message behind the running one.
 *    This SDK (0.84.1) offers only `steer`, `followUp` and `nextTurn`: there is no
 *    non-interrupting wake, so a message that arrives while the turn blocks a tool
 *    cannot reach the model before that tool returns. The OMP extension can use
 *    `aside` for exactly that case; Pi cannot, and the queue is not replayed.
 *    sendMessage returns void, so host acceptance is not observable from the
 *    extension: every event is recorded as attempted before the send, a synchronous
 *    failure and the receipt-less unknown outcome are logged truthfully, and neither
 *    is ever resent automatically. It runs for every session, including one hosted
 *    by a Runtime adapter, and never depends on the gateway injecting notifications
 *    over RPC. It never calls amg_open/amg_clear. It removes amg_wait from the
 *    registered surface: in an extension-managed session this stream is the only
 *    wake path, and there is no pull call for the agent to make.
 *
 * Tool ABI (pi, dist/core/extensions/types.d.ts): registerTool takes ToolDefinition with
 * a required `label` and `execute(toolCallId, params, signal, onUpdate, ctx)`. `toolCallId`
 * is forwarded as the HTTP `Idempotency-Key` header; tool arguments travel in `params`
 * and are never polluted.
 */

import { readFileSync } from "node:fs";
import { Type } from "@sinclair/typebox";
import { createInitialAttentionState,
	selectUnreadHint,
	canAttachUnreadContext,
	attachContextBlocks,
	parseAppsBadgeResult,
	applyBadgeResult,
	handleToolAttentionEffects,
	invalidateAttentionBadges,
	resetAttentionOnSessionChange,
	buildLocalCapabilitiesReport,
	CHECK_INTERVAL_MS,
	BADGE_QUERY_TIMEOUT_MS, normalizeGatewayUrl,
	createInitialSubscriptionContext,
	resetSubscriptionContextOnSessionChange,
	applySubscriptionList,
	failSubscriptionContext,
	selectSubscriptionContext,
	parseSubscriptionRecords,
	SUBSCRIPTION_CONTEXT_REFRESH_TIMEOUT_MS,
	SubscriptionRefresher } from "../shared/hints.js";
import { createEndpointOwnership, runSessionEndpoint, writeDebugLog, type EndpointOwnership } from "../shared/endpoint.js";
import { fetchToolSpecs, toolSchemaCachePath } from "../shared/tool_specs.js";
interface PiExtensionContext {
	sessionManager: {
		getSessionId(): string;
		getSessionFile(): string;
	};
	cwd?: string;
}

interface PiCustomMessage {
	customType: string;
	content: string;
	display: boolean;
	details?: unknown;
}

interface PiExtensionAPI {
	on(event: string, handler: (event: unknown, ctx: PiExtensionContext) => Promise<unknown> | unknown): void;
	registerTool(tool: {
		name: string;
		label: string;
		description: string;
		parameters: unknown;
		execute(
			toolCallId: string,
			params: unknown,
			signal: AbortSignal | undefined,
			onUpdate: ((partial: unknown) => void) | undefined,
			ctx: PiExtensionContext,
		): Promise<{ content: Array<{ type: "text"; text: string }>; details?: unknown; isError?: boolean }>;
	}): void;
	sendMessage(
		message: PiCustomMessage,
		options?: { triggerTurn?: boolean; deliverAs?: "steer" | "followUp" | "nextTurn" },
	): void;
}

interface ToolSchemaItem {
	name: string;
	description: string;
	inputSchema: Record<string, unknown>;
}

interface AmgNotificationSummary {
	title?: string;
	body?: string;
	truncated?: boolean;
}

interface AmgNotification {
	id?: string;
	event_id: string;
	app_id: string;
	summary?: AmgNotificationSummary;
}

function isNotification(value: unknown): value is AmgNotification {
	if (!value || typeof value !== "object" || !("event_id" in value)) {
		return false;
	}
	const ev = value.event_id;
	return typeof ev === "string" && ev.length > 0;
}

function notificationText(notif: AmgNotification): string {
	const summaryParts: string[] = [];
	if (notif.summary?.title) {
		summaryParts.push(notif.summary.title);
	}
	if (notif.summary?.body) {
		summaryParts.push(notif.summary.body);
	}
	const summaryText = summaryParts.join(" - ");
	const head = summaryText
		? `[AMG] ${notif.app_id} notification: ${summaryText}`
		: `[AMG] ${notif.app_id} notification`;
	// The summary already carries the whole message in the common case; point at
	// the full event only when the summary is cut, a placeholder, or has no body.
	const incomplete = notif.summary?.truncated === true || !notif.summary?.body?.trim();
	return incomplete
		? `${head}\n\nUse amg_open(${JSON.stringify({ event_id: notif.event_id })}) for the full content.`
		: head;
}

function delay(ms: number, signal?: AbortSignal): Promise<void> {
	const { promise, resolve } = Promise.withResolvers<void>();
	if (signal?.aborted) {
		resolve();
		return promise;
	}
	const timer = setTimeout(resolve, ms);
	signal?.addEventListener(
		"abort",
		() => {
			clearTimeout(timer);
			resolve();
		},
		{ once: true },
	);
	return promise;
}

// The transport credential for every AMG request. AMG_TOKEN_FILE holds the configured
// bearer; when it is absent or empty, the token an Inbox creation result returned is
// adopted privately for this process. The configured file is re-read per request so a
// rotated token needs no restart, and the credential never travels as a tool argument.
let adoptedCredential = "";
let notifyEndpointRestart: (() => void) | null = null;

function configuredCredential(): string {
	const path = process.env.AMG_TOKEN_FILE || "";
	if (!path) {
		return "";
	}
	try {
		return readFileSync(path, "utf8").trim();
	} catch (err) {
		throw new Error(`[AMG-Pi] AMG_TOKEN_FILE "${path}" could not be read: ${String(err)}`);
	}
}

// Every request — tool call, registration, session end, endpoint attempt — carries the same
// standard bearer: the configured AMG_TOKEN_FILE value when there is one, otherwise
// the credential this process adopted from an Inbox creation result.
function authHeader(): Record<string, string> {
	if (process.env.AMG_TOKEN_FILE) {
		const token = configuredCredential();
		return token ? { Authorization: `Bearer ${token}` } : {};
	}
	return adoptedCredential ? { Authorization: `Bearer ${adoptedCredential}` } : {};
}

// The creation result carries the Inbox receiver token. The client adopts it for its
// own requests when no credential is configured. A configured AMG_TOKEN_FILE always
// wins, and an already-adopted credential is never silently replaced by a different
// one: a second token stays the caller's to configure explicitly.
function adoptCredentialFromResult(result: unknown): void {
	if (process.env.AMG_TOKEN_FILE) {
		return;
	}
	if (!result || typeof result !== "object" || !("token" in result)) {
		return;
	}
	const raw = result.token;
	if (typeof raw !== "string" || raw.trim() === "") {
		return;
	}
	const token = raw.trim();
	if (adoptedCredential === "") {
		adoptedCredential = token;
		notifyEndpointRestart?.();
		return;
	}
	if (adoptedCredential !== token) {
		console.error("[AMG-Pi] a second Inbox credential was returned; this session keeps the credential it already adopted. Set AMG_TOKEN_FILE to select the bearer explicitly.");
	}
}

// This session registers with launch_bound: true, so a new-session launch takes its
// harness/workspace from the registration. The registered amg_subscribe schema drops
// those fields so the model is never offered them; the gateway stays the enforcing
// authority and rejects an override that still arrives.
// runtime is conditional: an ordinary caller still selects the execution target, so
// the field stays visible and the gateway requires it for every newly created
// new-session subscription. A session whose process runs under AMG_RUNTIME_ID inherits
// that runtime from its registration, so the field is dropped like harness/workspace.
function stripSetupObject(setup: Record<string, unknown>): Record<string, unknown> {
	const out: Record<string, unknown> = { ...setup };
	const props = out.properties;
	const boundKeys = ["harness", "workspace"];
	if (process.env.AMG_RUNTIME_ID) {
		boundKeys.push("runtime");
	}
	if (typeof props === "object" && props !== null && !Array.isArray(props)) {
		const kept: Record<string, unknown> = { ...(props as Record<string, unknown>) };
		for (const key of boundKeys) {
			delete kept[key];
		}
		out.properties = kept;
	}
	if (Array.isArray(out.required)) {
		out.required = out.required.filter(entry => !boundKeys.includes(entry));
	}
	return out;
}

function stripBoundLaunchFields(node: unknown): unknown {
	if (Array.isArray(node)) {
		return node.map(stripBoundLaunchFields);
	}
	if (typeof node !== "object" || node === null) {
		return node;
	}
	const out: Record<string, unknown> = {};
	for (const [key, value] of Object.entries(node as Record<string, unknown>)) {
		if (key === "new-session-setup" && typeof value === "object" && value !== null && !Array.isArray(value)) {
			out[key] = stripSetupObject(value as Record<string, unknown>);
			continue;
		}
		out[key] = stripBoundLaunchFields(value);
	}
	return out;
}

async function callAmgTool(
	gatewayUrl: string,
	sessionId: string,
	toolName: string,
	params: Record<string, unknown>,
	signal?: AbortSignal,
	operationId?: string,
): Promise<string> {
	const headers: Record<string, string> = {
		"Content-Type": "application/json",
		"X-AMG-Session-ID": sessionId,
		...authHeader(),
	};
	if (operationId) {
		headers["Idempotency-Key"] = operationId;
	}

	const res = await fetch(`${gatewayUrl}/api/v1/tools/${toolName}`, {
		method: "POST",
		headers,
		body: JSON.stringify(params ?? {}),
		signal,
	});

	if (!res.ok) {
		const rawText = await res.text().catch(() => "");
		throw new Error(`AMG tool ${toolName} failed (${res.status}): ${rawText}`);
	}

	return await res.text();
}

export default async function amgPiExtension(pi: PiExtensionAPI): Promise<void> {
	const rawGatewayUrl = process.env.AMG_URL;
	if (!rawGatewayUrl) {
		return;
	}

	const gatewayUrl = normalizeGatewayUrl(rawGatewayUrl) ?? rawGatewayUrl.replace(/\/+$/, "");
	const triggerId = process.env.AMG_TRIGGER_ID || "";
	// Stable Agent identity of the session that launched this one. Absent for a
	// standalone plugin session, where the gateway derives the owner from the
	// registered harness plus canonical workspace.
	const ownerId = process.env.AMG_AGENT_ID || "";

	let activeSessionId = "";
	let sessionGeneration = 0;
	let endpointStopped = false;
	let endpointRunning = false;
	let currentEndpointAbort: AbortController | null = null;
	const endpointOwnerships = new Map<string, EndpointOwnership>();
	const getEndpointOwnership = (sessionId: string): EndpointOwnership => {
		let ownership = endpointOwnerships.get(sessionId);
		if (!ownership) {
			ownership = createEndpointOwnership();
			endpointOwnerships.set(sessionId, ownership);
		}
		return ownership;
	};
	// Monotonic attempt epoch: a draining attempt can never clear the running
	// flag of the one that replaced it, even within the same session generation.
	let endpointEpoch = 0;
	// The generation and session the running endpoint serves.
	let endpointGeneration = -1;
	let endpointSessionId = "";
	const shutdownAbort = new AbortController();
	// Attempt ledger shared by the endpoint and the agent's own amg_wait results, so
	// a notification is never attempted twice and the endpoint never echoes a wait
	// the agent already consumed. It records attempts, not host acceptance: the
	// SDK's sendMessage returns void, so acceptance is not observable here.
	const attemptedEventIDs = new Set<string>();

	// Attention and unread hints state
	const attentionState = createInitialAttentionState();
	let currentBadgeAbort: AbortController | null = null;
	let badgeCheckerGeneration = -1;
	let badgeCheckerStopped = false;

	// Subscription responses remain bound to the session that requested them.
	const subscriptionState = createInitialSubscriptionContext();
	const subscriptionRefresher = new SubscriptionRefresher();

	const queryBadges = async (sessionId: string, sessionGen: number): Promise<void> => {
		if (
			endpointStopped ||
			badgeCheckerStopped ||
			!sessionId ||
			sessionGen !== sessionGeneration ||
			shutdownAbort.signal.aborted
		) {
			return;
		}
		if (currentBadgeAbort) {
			currentBadgeAbort.abort("superseded");
			currentBadgeAbort = null;
		}
		const badgeAbort = new AbortController();
		currentBadgeAbort = badgeAbort;
		const reqBadgeGen = attentionState.badgeGeneration;

		try {
			const timeoutSignal = AbortSignal.timeout(BADGE_QUERY_TIMEOUT_MS);
			const combinedSignal = AbortSignal.any([
				badgeAbort.signal,
				shutdownAbort.signal,
				timeoutSignal,
			]);
			const rawText = await callAmgTool(
				gatewayUrl,
				sessionId,
				"amg_apps",
				{},
				combinedSignal,
			);
			if (currentBadgeAbort === badgeAbort) {
				currentBadgeAbort = null;
			}
			const parsed = parseAppsBadgeResult(rawText);
			applyBadgeResult(
				attentionState,
				{ sessionId, sessionGeneration: sessionGen, badgeGeneration: reqBadgeGen },
				{
					activeSessionId,
					sessionGeneration,
					aborted: badgeAbort.signal.aborted || shutdownAbort.signal.aborted,
				},
				parsed,
				Date.now(),
			);
		} catch (err) {
			if (currentBadgeAbort === badgeAbort) {
				currentBadgeAbort = null;
			}
			if (badgeAbort.signal.aborted || endpointStopped || badgeCheckerStopped || shutdownAbort.signal.aborted) {
				return;
			}
			if (
				sessionId !== activeSessionId ||
				sessionGen !== sessionGeneration ||
				reqBadgeGen !== attentionState.badgeGeneration
			) {
				return;
			}
			attentionState.snapshot = null;
			attentionState.badgeGeneration++;
			console.error(`[AMG-Pi] badge check failed, cleared snapshot: ${String(err)}`);
		}
	};

	// Read stored subscriptions within a bounded turn budget. Two context hooks
	// that describe the same session, generation and context generation share one
	// read instead of aborting each other, so neither can project the previous
	// list while the newest one is still in flight.
	const querySubscriptions = async (
		sessionId: string,
		sessionGen: number,
		timeoutMs: number = BADGE_QUERY_TIMEOUT_MS,
	): Promise<void> => {
		if (
			endpointStopped ||
			badgeCheckerStopped ||
			!sessionId ||
			sessionGen !== sessionGeneration ||
			shutdownAbort.signal.aborted
		) {
			return;
		}
		const request = {
			sessionId,
			sessionGeneration: sessionGen,
			contextGeneration: subscriptionState.contextGeneration,
		};
		const read = subscriptionRefresher.run(request, async signal => {
			const liveState = (): { activeSessionId: string; sessionGeneration: number; aborted: boolean } => ({
				activeSessionId,
				sessionGeneration,
				aborted: signal.aborted || shutdownAbort.signal.aborted,
			});
			try {
				const combinedSignal = AbortSignal.any([
					signal,
					shutdownAbort.signal,
					AbortSignal.timeout(timeoutMs),
				]);
				const rawText = await callAmgTool(gatewayUrl, sessionId, "amg_subscriptions", {}, combinedSignal);
				const records = parseSubscriptionRecords(rawText);
				if (records === null) {
					if (failSubscriptionContext(subscriptionState, request, liveState(), "invalid subscription list")) {
						console.error("[AMG-Pi] subscription check failed: amg_subscriptions returned an invalid list");
					}
					return;
				}
				applySubscriptionList(subscriptionState, request, liveState(), records);
			} catch (err) {
				if (signal.aborted || endpointStopped || badgeCheckerStopped || shutdownAbort.signal.aborted) {
					return;
				}
				if (failSubscriptionContext(subscriptionState, request, liveState(), String(err))) {
					console.error(`[AMG-Pi] subscription check failed: ${String(err)}`);
				}
			}
		});
		await read.refresh.promise;
	};

	const startBadgeChecker = (sessionId: string, sessionGen: number): void => {
		if (endpointStopped || badgeCheckerStopped || !sessionId || sessionGen !== sessionGeneration) {
			return;
		}
		if (badgeCheckerGeneration === sessionGen) {
			return;
		}
		badgeCheckerGeneration = sessionGen;
		void (async () => {
			while (
				!endpointStopped &&
				!badgeCheckerStopped &&
				!shutdownAbort.signal.aborted &&
				sessionGen === sessionGeneration &&
				sessionId === activeSessionId
			) {
				try {
					await queryBadges(sessionId, sessionGen);
				} catch {
				}
				if (
					endpointStopped ||
					badgeCheckerStopped ||
					shutdownAbort.signal.aborted ||
					sessionGen !== sessionGeneration ||
					sessionId !== activeSessionId
				) {
					break;
				}
				try {
					await delay(CHECK_INTERVAL_MS, shutdownAbort.signal);
				} catch {
					break;
				}
			}
		})().catch(() => {});
	};

	const restartEndpoint = (): void => {
		if (endpointStopped || !activeSessionId) {
			return;
		}
		// A newly adopted credential must reach the stream, so the live attempt is
		// replaced instead of being left with the headers it started with.
		startEndpoint(activeSessionId, sessionGeneration, true);
	};
	notifyEndpointRestart = restartEndpoint;

	const injectNotification = (notif: AmgNotification, sessionId: string, gen: number): void => {
		// Identity guard: pi.sendMessage targets the session current at send time, so
		// a send is only attempted while the notification's generation is still
		// current and its session is still the registered identity. Any mismatch —
		// including the window between the host's internal session swap and the
		// session_before_switch event — drops the event instead of injecting one
		// session's signal into another session's conversation. A dropped event is
		// never replayed.
		if (gen !== sessionGeneration || sessionId !== activeSessionId) {
			return;
		}
		if (attemptedEventIDs.has(notif.event_id)) {
			return;
		}
		// Best effort: the event is recorded as attempted up front. pi.sendMessage
		// returns void, so there is no receipt — the host accepts, queues or drops the
		// message asynchronously and none of that is observable here. A failed or
		// unknown attempt is never resent automatically.
		attemptedEventIDs.add(notif.event_id);
		try {
			pi.sendMessage(
				{
					customType: "amg-notification",
					content: notificationText(notif),
					display: true,
					details: { event_id: notif.event_id, app_id: notif.app_id, ...(notif.summary ? { summary: notif.summary } : {}) },
				},
				// followUp is the strongest option this SDK exposes: 0.84.1 has no
				// aside, so nothing here can end a tool that is still running. The
				// message waits for the turn's next yield and is not replayed.
				{ deliverAs: "followUp", triggerTurn: true },
			);
			// The send returned without throwing, which is not acceptance: the SDK
			// exposes no receipt, so the outcome stays unknown.
			writeDebugLog(`[AMG-Pi] notification sent for event ${notif.event_id}; no acceptance receipt available, outcome unknown (never resent)`);
		} catch (err) {
			console.error(`[AMG-Pi] notification send failed for event ${notif.event_id}: ${String(err)} (not resent automatically)`);
		}
	};

	// Task-scoped frames. The Task App addresses this session because Core recorded
	// it as a Task participant, so the frames are injected as their own message
	// kinds with the full content: the durable Event stays the record, and this
	// injection is a one-shot wake that is never resent.
	const injectTaskFrame = (
		value: unknown,
		sessionId: string,
		gen: number,
		kind: "task-message" | "task-control",
	): void => {
		if (gen !== sessionGeneration || sessionId !== activeSessionId) {
			return;
		}
		if (!value || typeof value !== "object") {
			return;
		}
		const frame = value as Record<string, unknown>;
		if (kind === "task-message") {
			const eventID = typeof frame.event_id === "string" ? frame.event_id : "";
			const content = typeof frame.content === "string" ? frame.content : "";
			if (!eventID || !content) {
				return;
			}
			if (attemptedEventIDs.has(eventID)) {
				return;
			}
			attemptedEventIDs.add(eventID);
			const from = typeof frame.from === "string" ? frame.from : "unknown participant";
			const reply = typeof frame.reply_to === "string" ? frame.reply_to : "agent://@amg/unknown";
			try {
				pi.sendMessage(
					{
						customType: "amg-task-message",
						content: `[AMG task message] task ${String(frame.task_id)} from ${from} (reply ${reply})\n\n${content}`,
						display: true,
						details: { event_id: eventID, task_id: frame.task_id, from: frame.from, reply_to: frame.reply_to },
					},
					{ deliverAs: "followUp", triggerTurn: true },
				);
			} catch (err) {
				console.error(`[AMG-Pi] task message injection failed for event ${eventID}: ${String(err)} (never resent)`);
			}
			return;
		}
		if (frame.kind !== "task_cancelled") {
			return;
		}
		try {
			pi.sendMessage(
				{
					customType: "amg-task-control",
					content: `[AMG] task ${String(frame.task_id)} was cancelled by its initiator. Stop work on it; this is a cooperative cancellation, not a process kill.`,
					display: true,
					details: { task_id: frame.task_id, kind: frame.kind },
				},
				{ deliverAs: "followUp", triggerTurn: true },
			);
		} catch (err) {
			console.error(`[AMG-Pi] task control injection failed: ${String(err)}`);
		}
	};

	// The endpoint lease expires without an acknowledgement, so this client must
	// answer the gateway's one-use challenge. A rejected acknowledgement means the
	// stream's generation is dead: the endpoint is replaced with a fresh attach,
	// otherwise the session stays permanently unreachable for Task messages.
	const acknowledgeHeartbeat = (
		heartbeat: unknown,
		sessionId: string,
		gen: number,
	): void => {
		if (gen !== sessionGeneration || sessionId !== activeSessionId) {
			return;
		}
		if (!heartbeat || typeof heartbeat !== "object") {
			return;
		}
		const hb = heartbeat as Record<string, unknown>;
		const generation = typeof hb.generation === "string" ? hb.generation : "";
		const challenge = typeof hb.challenge_id === "string" ? hb.challenge_id : "";
		if (!generation || !challenge) {
			return;
		}
		void fetch(`${gatewayUrl}/api/v1/sessions/${encodeURIComponent(sessionId)}/endpoint/heartbeat`, {
			method: "POST",
			headers: { "Content-Type": "application/json", "X-AMG-Session-ID": sessionId, ...authHeader() },
			body: JSON.stringify({ generation, challenge_id: challenge }),
			signal: shutdownAbort.signal,
		})
			.then((res) => {
				if (res.ok) {
					return;
				}
				console.error(`[AMG-Pi] endpoint heartbeat rejected (${res.status}), reattaching`);
				if (!endpointStopped && gen === sessionGeneration) {
					startEndpoint(sessionId, gen, true);
				}
			})
			.catch((err) => {
				console.error(`[AMG-Pi] endpoint heartbeat acknowledgement failed: ${String(err)}`);
			});
	};

	const startEndpoint = (sessionId: string, gen: number, force = false): void => {
		if (endpointStopped || !sessionId || gen !== sessionGeneration) {
			return;
		}
		if (!force && endpointRunning && endpointGeneration === gen && endpointSessionId === sessionId) {
			return;
		}
		const ownership = getEndpointOwnership(sessionId);
		// One session owns one endpoint: any attempt still running is aborted
		// before the new one starts, so a departed generation or a superseded
		// attempt never shares the stream with its replacement.
		if (currentEndpointAbort) {
			currentEndpointAbort.abort("superseded");
		}
		const epoch = ++endpointEpoch;
		const abort = new AbortController();
		currentEndpointAbort = abort;
		endpointGeneration = gen;
		endpointSessionId = sessionId;
		endpointRunning = true;
		// The shutdown signal joins every attempt, so a shutdown stops a live
		// stream and a pending retry alike.
		const signal = AbortSignal.any([abort.signal, shutdownAbort.signal]);
		void (async () => {
			try {
				const result = await runSessionEndpoint({
					gatewayUrl,
					sessionId,
					ownership,
					// Read per attempt: a rotated AMG_TOKEN_FILE or a freshly adopted
					// Inbox credential reaches the reconnect without a restart.
					headers: authHeader,
					signal,
					onNotification: (notification) => {
						// A frame from a departed generation is dropped here, never
						// replayed into whichever session is live now.
						if (gen !== sessionGeneration || sessionId !== activeSessionId) {
							return;
						}
						if (isNotification(notification)) {
							injectNotification(notification, sessionId, gen);
						}
					},
					onTaskMessage: (message) => injectTaskFrame(message, sessionId, gen, "task-message"),
					onControl: (control) => injectTaskFrame(control, sessionId, gen, "task-control"),
					onHeartbeat: (heartbeat) => acknowledgeHeartbeat(heartbeat, sessionId, gen),
					log: (message) => writeDebugLog(`[AMG-Pi] ${message}`),
				});
				if (result.reason === "rejected" && !endpointStopped && gen === sessionGeneration) {
					console.error(`[AMG-Pi] notification endpoint rejected (${result.status ?? "unknown"}), stopping`);
				}
			} catch (err) {
				if (endpointStopped || gen !== sessionGeneration || shutdownAbort.signal.aborted) {
					return;
				}
				console.error(`[AMG-Pi] notification endpoint failed: ${String(err)}`);
			} finally {
				// Only the newest attempt may clear the running flag; a draining
				// predecessor must leave its replacement's state alone.
				if (endpointEpoch === epoch) {
					endpointRunning = false;
					if (currentEndpointAbort === abort) {
						currentEndpointAbort = null;
					}
				}
			}
		})();
	};

	pi.on("session_start", async (_event, ctx: PiExtensionContext) => {
		let registered = false;
		try {
			const sessionId = ctx.sessionManager.getSessionId();
			activeSessionId = sessionId;
			sessionGeneration++;
			resetAttentionOnSessionChange(attentionState);
			resetSubscriptionContextOnSessionChange(subscriptionState);
			const cwd = process.env.AMG_WORKSPACE || ctx.cwd || process.cwd();

			const res = await fetch(`${gatewayUrl}/api/v1/sessions`, {
				method: "POST",
				headers: { "Content-Type": "application/json", ...authHeader() },
				body: JSON.stringify({
					id: sessionId,
					kind: "session",
					title: `Pi Session ${sessionId.slice(0, 8)}`,
					harness: "pi",
					workspace: cwd,
					status: "active",
					connected: true,
					trigger_id: triggerId,
					owner_id: ownerId || undefined,
					launch_settings: {
						harness: "pi",
						workspace: cwd,
						...(process.env.AMG_RUNTIME_ID ? { runtime: process.env.AMG_RUNTIME_ID } : {}),
					},
					launch_bound: true,
				}),
			});
			if (!res.ok) {
				const body = await res.text().catch(() => "");
				console.error(`[AMG-Pi] Failed to register session: ${res.status} ${body}`);
				return;
			}
			registered = true;
		} catch (err) {
			console.error(`[AMG-Pi] Failed to register session: ${String(err)}`);
			return;
		}

		if (!registered) {
			return;
		}

		startEndpoint(activeSessionId, sessionGeneration);
		startBadgeChecker(activeSessionId, sessionGeneration);
		const report = buildLocalCapabilitiesReport(true, "followUp");
		writeDebugLog(`[AMG-Pi] session ${activeSessionId} connected: query="${report.query}", hint="${report.hint}", notification="${report.notification}"`);
	});

	pi.on("session_before_switch", async (_event, ctx?: PiExtensionContext) => {
		sessionGeneration++;
		resetAttentionOnSessionChange(attentionState);
		resetSubscriptionContextOnSessionChange(subscriptionState);
		const sessionId = ctx?.sessionManager?.getSessionId() || activeSessionId;
		const gen = sessionGeneration;
		if (currentBadgeAbort) {
			currentBadgeAbort.abort("session_before_switch");
			currentBadgeAbort = null;
		}
		subscriptionRefresher.abort("session_before_switch");
		if (currentEndpointAbort) {
			currentEndpointAbort.abort("session_before_switch");
		}
		if (sessionId) {
			startEndpoint(sessionId, gen);
			startBadgeChecker(sessionId, gen);
		}
	});

	pi.on("session_shutdown", async (_event, ctx?: PiExtensionContext) => {
		endpointStopped = true;
		badgeCheckerStopped = true;
		sessionGeneration++;
		resetAttentionOnSessionChange(attentionState);
		resetSubscriptionContextOnSessionChange(subscriptionState);
		shutdownAbort.abort();
		if (currentBadgeAbort) {
			currentBadgeAbort.abort("shutdown");
			currentBadgeAbort = null;
		}
		subscriptionRefresher.abort("shutdown");
		if (currentEndpointAbort) {
			currentEndpointAbort.abort("shutdown");
		}
		const sessionId = ctx?.sessionManager?.getSessionId() || activeSessionId;
		if (!sessionId) {
			return;
		}
		try {
			const ownership = getEndpointOwnership(sessionId);
			const res = await fetch(`${gatewayUrl}/api/v1/sessions/${encodeURIComponent(sessionId)}/end`, {
				method: "POST",
				headers: {
					"Content-Type": "application/json",
					...authHeader(),
					"X-AMG-Session-ID": sessionId,
					"X-AMG-Endpoint-Claim": ownership.claim,
					...(ownership.generation ? { "X-AMG-Endpoint-Generation": ownership.generation } : {}),
				},
				body: JSON.stringify({}),
			});
			if (!res.ok) {
				const body = await res.text().catch(() => "");
				console.error(`[AMG-Pi] Failed to report session end: ${res.status} ${body}`);
			}
		} catch (err) {
			console.error(`[AMG-Pi] Failed to report session end: ${String(err)}`);
		}
	});
	pi.on("context", async (event: unknown, ctx: PiExtensionContext) => {
		if (!event || typeof event !== "object" || !("messages" in event) || !Array.isArray(event.messages)) {
			return;
		}
		const messages = event.messages as Array<{ role: string; [key: string]: unknown }>;
		if (!activeSessionId || ctx.sessionManager.getSessionId() !== activeSessionId) {
			return;
		}
		if (!canAttachUnreadContext(messages)) {
			return;
		}
		const contextSessionId = activeSessionId;
		const contextSessionGeneration = sessionGeneration;
		await querySubscriptions(contextSessionId, contextSessionGeneration, SUBSCRIPTION_CONTEXT_REFRESH_TIMEOUT_MS);
		if (
			activeSessionId !== contextSessionId ||
			sessionGeneration !== contextSessionGeneration ||
			ctx.sessionManager.getSessionId() !== contextSessionId
		) {
			return;
		}
		const blocks: string[] = [];
		const hint = selectUnreadHint(attentionState, Date.now());
		if (hint) {
			blocks.push(hint);
		}
		// Not throttled like the weak unread hint: this is the turn's starting
		// picture of what the session is watching. Empty adds nothing; a failed
		// refresh adds the unavailable notice.
		const subscriptions = selectSubscriptionContext(
			subscriptionState,
			activeSessionId,
			sessionGeneration,
			Date.now(),
		);
		if (subscriptions) {
			blocks.push(subscriptions);
		}
		if (blocks.length === 0) {
			return;
		}
		return {
			messages: attachContextBlocks(messages, blocks),
		};
	});


	// 3. Dynamic Tool Schemas Registration
	// GET /api/v1/tool-schemas is the single source of tool definitions: the registered
	// surface is exactly what the gateway declares, with no local spec table behind it.
	// Unreachable, non-OK, malformed or empty discovery fails initialization instead of
	// offering the session a tool surface the gateway never defined.
	// Discovery waits up to 15s per attempt and retries one transient failure (shared/tool_specs.ts).
	const schemaUrl = `${gatewayUrl}/api/v1/tool-schemas`;
	let toolSpecs: ToolSchemaItem[];
	try {
		toolSpecs = (await fetchToolSpecs(schemaUrl, {
			cachePath: toolSchemaCachePath(gatewayUrl),
			allowStale: true,
			onStale: err => {
				console.error(`[AMG-Pi] tool schema discovery used the cached catalog: ${String(err)}`);
			},
		}))
			.filter(spec => spec.name !== "amg_wait")
			.map(spec => spec.name === "amg_subscribe"
				? { ...spec, inputSchema: stripBoundLaunchFields(spec.inputSchema) as Record<string, unknown> }
				: spec);
	} catch (err) {
		throw new Error(
			`[AMG-Pi] tool schema discovery failed (${schemaUrl}): ${err instanceof Error ? err.message : String(err)}`,
		);
	}

	for (const spec of toolSpecs) {
		pi.registerTool({
			name: spec.name,
			label: spec.name,
			description: spec.description,
			parameters: Type.Unsafe(spec.inputSchema),
			async execute(toolCallId, params, signal, _onUpdate, _ctx) {
				const callGen = sessionGeneration;
				const callSessionId = activeSessionId;
				try {
					const rawText = await callAmgTool(
						gatewayUrl,
						activeSessionId,
						spec.name,
						params as Record<string, unknown>,
						signal,
						toolCallId,
					);
					let parsed: unknown = null;
					try {
						parsed = JSON.parse(rawText);
					} catch {}
					if (spec.name === "amg_wait" && isNotification(parsed)) {
						attemptedEventIDs.add(parsed.event_id);
					}
					if (spec.name === "amg_inbox_create") {
						adoptCredentialFromResult(parsed);
					}
					const effects = handleToolAttentionEffects(
						attentionState,
						spec.name,
						params,
						callGen,
						sessionGeneration,
						callSessionId,
						activeSessionId,
					);
					if (effects.shouldRefreshBadges) {
						void queryBadges(activeSessionId, sessionGeneration);
					}
					return {
						content: [
							{
								type: "text",
								text: rawText,
							},
						],
						details: { tool: spec.name, ok: true },
					};
				} catch (err) {
					return {
						content: [{ type: "text", text: String(err) }],
						details: { tool: spec.name, ok: false },
						isError: true,
					};
				}
			},
		});
	}
}
