/**
 * AMG Extension for Pi (@earendil-works/pi-coding-agent)
 *
 * Dedicated Pi extension with zero OMP runtime imports:
 * 1. Registration: on `session_start`, capture the authoritative session UUID via
 *    ctx.sessionManager.getSessionId() and POST /api/v1/sessions carrying the launch
 *    context: `owner_id` (stable Agent identity from AMG_AGENT_ID when present),
 *    `launch_settings` (inherited harness/workspace, plus runtime from AMG_RUNTIME_ID
 *    when the process runs under a registered Runtime) and `launch_bound: true`.
 * 2. Termination: on `session_shutdown`, POST /api/v1/sessions/{id}/end and stop polling.
 * 3. Tools: fetch the tool definitions from GET /api/v1/tool-schemas — the single
 *    definition source — strip the bound harness/workspace (and runtime, when the
 *    process runs under AMG_RUNTIME_ID) out of amg_subscribe's new-session-setup,
 *    register them with Type.Unsafe, and proxy calls unchanged to
 *    POST /api/v1/tools/{name}. Unreachable, non-OK, malformed or empty discovery
 *    fails initialization instead of falling back to a local spec set. The surface
 *    stays dynamic: a tool the gateway adds (an Inbox create tool, the Runtime
 *    directory) is registered without a local change.
 * 4. Credential: every request — registration, session end, tool calls and the
 *    background amg_wait poll — carries the standard `Authorization: Bearer` value
 *    read from AMG_TOKEN_FILE. With no configured credential, the token returned by
 *    an Inbox creation result is adopted privately in memory for later calls and the
 *    background poll is woken to use it. The token never becomes a business tool
 *    argument, never replaces a configured credential, and an unreadable configured
 *    file fails the request closed instead of falling back to another identity.
 * 5. Notify injection: the background long-poll on amg_wait is the session's only
 *    notification path. Each injected message carries the event's own summary
 *    (title/body) plus its Event ID, and is sent into the live session with
 *    pi.sendMessage(..., { deliverAs: "followUp", triggerTurn: true }): an idle
 *    session starts a turn, a busy session queues the message behind the running one.
 *    sendMessage returns void, so host acceptance is not observable from the
 *    extension: every event is recorded as attempted before the send, a synchronous
 *    failure and the receipt-less unknown outcome are logged truthfully, and neither
 *    is ever resent automatically. It runs for every session, including one hosted
 *    by a Runtime adapter, and never depends on the gateway injecting notifications
 *    over RPC. It never calls amg_open/amg_clear.
 *
 * Tool ABI (pi, dist/core/extensions/types.d.ts): registerTool takes ToolDefinition with
 * a required `label` and `execute(toolCallId, params, signal, onUpdate, ctx)`. The second
 * argument carries the tool arguments — never the call id.
 */

import { readFileSync } from "node:fs";
import { Type } from "@sinclair/typebox";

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
	on(event: string, handler: (event: unknown, ctx: PiExtensionContext) => Promise<void> | void): void;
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
	if (summaryText) {
		return `[AMG] ${notif.app_id} notification: ${summaryText}. Use amg_open(event_id: "${notif.event_id}") or amg_notifications to read it.`;
	}
	return `[AMG] ${notif.app_id} notification. Use amg_open(event_id: "${notif.event_id}") or amg_notifications to read it.`;
}

function delay(ms: number): Promise<void> {
	const { promise, resolve } = Promise.withResolvers<void>();
	setTimeout(resolve, ms);
	return promise;
}

// The transport credential for every AMG request. AMG_TOKEN_FILE holds the configured
// bearer; when it is absent or empty, the token an Inbox creation result returned is
// adopted privately for this process. The configured file is re-read per request so a
// rotated token needs no restart, and the credential never travels as a tool argument.
let adoptedCredential = "";
let notifyPollerRestart: (() => void) | null = null;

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

// Every request — tool call, registration, session end, poll — carries the same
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
		notifyPollerRestart?.();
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

// AmgHttpError marks a gateway response the poller must not reconnect over: a
// business or validation rejection is a real answer, not a transport failure.
class AmgHttpError extends Error {
	constructor(
		readonly status: number,
		readonly toolName: string,
		body: string,
	) {
		super(`AMG tool ${toolName} failed (${status}): ${body}`);
	}
}

async function callAmgTool(
	gatewayUrl: string,
	sessionId: string,
	toolName: string,
	params: Record<string, unknown>,
	signal?: AbortSignal,
): Promise<unknown> {
	const res = await fetch(`${gatewayUrl}/api/v1/tools/${toolName}`, {
		method: "POST",
		headers: {
			"Content-Type": "application/json",
			"X-AMG-Session-ID": sessionId,
			...authHeader(),
		},
		body: JSON.stringify(params ?? {}),
		signal,
	});

	if (!res.ok) {
		const errText = await res.text().catch(() => "");
		throw new AmgHttpError(res.status, toolName, errText);
	}

	const contentType = res.headers.get("content-type") || "";
	if (contentType.includes("application/json")) {
		return await res.json();
	}
	return await res.text();
}

export default async function amgPiExtension(pi: PiExtensionAPI): Promise<void> {
	const rawGatewayUrl = process.env.AMG_URL;
	if (!rawGatewayUrl) {
		return;
	}

	const gatewayUrl = rawGatewayUrl.replace(/\/+$/, "");
	const triggerId = process.env.AMG_TRIGGER_ID || "";
	// Stable Agent identity of the session that launched this one. Absent for a
	// standalone plugin session, where the gateway derives the owner from the
	// registered harness plus canonical workspace.
	const ownerId = process.env.AMG_AGENT_ID || "";

	let activeSessionId = "";
	let pollerStopped = false;
	let pollerRunning = false;
	let currentPollAbort: AbortController | null = null;
	const shutdownAbort = new AbortController();
	// Attempt ledger shared by the poller and the agent's own amg_wait results, so a
	// notification is never attempted twice and the poller never echoes a wait the
	// agent already consumed. It records attempts, not host acceptance: the SDK's
	// sendMessage returns void, so acceptance is not observable here.
	const attemptedEventIDs = new Set<string>();

	const restartPoller = (): void => {
		if (pollerStopped || !activeSessionId) {
			return;
		}
		if (currentPollAbort) {
			currentPollAbort.abort("credential_adopted");
		}
		if (!pollerRunning) {
			startPoller();
		}
	};
	notifyPollerRestart = restartPoller;

	const injectNotification = (notif: AmgNotification): void => {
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
				{ deliverAs: "followUp", triggerTurn: true },
			);
			// The send returned without throwing, which is not acceptance: the SDK
			// exposes no receipt, so the outcome stays unknown.
			console.log(
				`[AMG-Pi] notification sent for event ${notif.event_id}; no acceptance receipt available, outcome unknown (never resent)`,
			);
		} catch (err) {
			console.error(`[AMG-Pi] notification send failed for event ${notif.event_id}: ${String(err)} (not resent automatically)`);
		}
	};

	const startPoller = (): void => {
		if (pollerStopped || pollerRunning || !activeSessionId) {
			return;
		}
		pollerRunning = true;
		void (async () => {
			try {
				while (!pollerStopped && activeSessionId && !shutdownAbort.signal.aborted) {
					const pollAbort = new AbortController();
					currentPollAbort = pollAbort;
					try {
						const result = await callAmgTool(
							gatewayUrl,
							activeSessionId,
							"amg_wait",
							{ timeout_ms: 30000 },
							pollAbort.signal,
						);
						if (isNotification(result)) {
							injectNotification(result);
						}
					} catch (err) {
						if (pollerStopped || shutdownAbort.signal.aborted) {
							return;
						}
						if (pollAbort.signal.aborted) {
							continue;
						}
						// A 4xx is a real answer — a missing or non-authorizing credential, or
						// an invalid session — and is never retried. A 5xx is the gateway or
						// an intermediary failing, so it reconnects like a dropped transport
						// instead of stopping the session's only notification path.
						if (err instanceof AmgHttpError && err.status < 500) {
							console.error(`[AMG-Pi] notify poll rejected (${err.status}), stopping: ${err.message}`);
							return;
						}
						console.error(`[AMG-Pi] notify poll transport error, reconnecting: ${String(err)}`);
						await delay(1000);
					} finally {
						if (currentPollAbort === pollAbort) {
							currentPollAbort = null;
						}
					}
				}
			} finally {
				pollerRunning = false;
			}
		})();
	};

	pi.on("session_start", async (_event, ctx: PiExtensionContext) => {
		try {
			const sessionId = ctx.sessionManager.getSessionId();
			activeSessionId = sessionId;
			const cwd = process.env.AMG_WORKSPACE || ctx.cwd || process.cwd();

			await fetch(`${gatewayUrl}/api/v1/sessions`, {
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
		} catch (err) {
			console.error(`[AMG-Pi] Failed to register session: ${String(err)}`);
		}

		// The poller is this session's notification path, including when a Runtime owns
		// the session: no gateway-side injection carries AMG notifications into the
		// conversation, so this poll is the one and only path and is never switched off.
		startPoller();
	});

	pi.on("session_shutdown", async () => {
		pollerStopped = true;
		shutdownAbort.abort();
		if (currentPollAbort) {
			currentPollAbort.abort();
		}
		if (!activeSessionId) {
			return;
		}
		try {
			await fetch(`${gatewayUrl}/api/v1/sessions/${encodeURIComponent(activeSessionId)}/end`, {
				method: "POST",
				headers: { "Content-Type": "application/json", ...authHeader() },
				body: JSON.stringify({}),
			});
		} catch (err) {
			console.error(`[AMG-Pi] Failed to report session end: ${String(err)}`);
		}
	});

	// 3. Dynamic Tool Schemas Registration
	// GET /api/v1/tool-schemas is the single source of tool definitions: the registered
	// surface is exactly what the gateway declares, with no local spec table behind it.
	// Unreachable, non-OK, malformed or empty discovery fails initialization instead of
	// offering the session a tool surface the gateway never defined.
	const schemaUrl = `${gatewayUrl}/api/v1/tool-schemas`;
	let toolSpecs: ToolSchemaItem[];
	try {
		const schemaRes = await fetch(schemaUrl, { signal: AbortSignal.timeout(1500) });
		if (!schemaRes.ok) {
			throw new Error(`HTTP ${schemaRes.status}`);
		}
		const fetched: unknown = await schemaRes.json();
		if (!Array.isArray(fetched) || fetched.length === 0) {
			throw new Error("the endpoint returned no tool definitions");
		}
		toolSpecs = (fetched as ToolSchemaItem[]).map(spec => spec.name === "amg_subscribe"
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
			async execute(_toolCallId, params, _signal, _onUpdate, _ctx) {
				// Schema validation already ran; the SDK hands the validated argument
				// object here as the second parameter, and it is forwarded to the gateway
				// unchanged: a new-session snapshot resolves harness/workspace from this
				// session's registration, so an override is rejected there, not scrubbed.
				try {
					const result = await callAmgTool(
						gatewayUrl,
						activeSessionId,
						spec.name,
						params as Record<string, unknown>,
					);
					// Record ids the agent consumed through its own wait, so the poller
					// does not attempt to inject the same notification again.
					if (spec.name === "amg_wait" && isNotification(result)) {
						attemptedEventIDs.add(result.event_id);
					}
					// The Inbox creation result carries the receiver token; adopt it
					// privately for this process's own requests.
					if (spec.name === "amg_inbox_create") {
						adoptCredentialFromResult(result);
					}
					return {
						content: [
							{
								type: "text",
								text: typeof result === "string" ? result : JSON.stringify(result, null, 2),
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
