/**
 * AMG Extension for OMP (@oh-my-pi/pi-coding-agent)
 *
 * Connects OMP to AMG (Agent Multiplexer Gateway):
 * 1. Registration: on `session_start` and on every `session_switch` (the event the
 *    SDK emits for every actual identity switch — /new, fork, resume), capture the
 *    current session UUID via ctx.sessionManager.getSessionId() and POST
 *    /api/v1/sessions carrying the same immutable launch facts for every identity:
 *    `owner_id` (stable Agent identity from AMG_AGENT_ID, or captured from the
 *    gateway's authoritative response on initial session_start registration),
 *    `launch_settings` (inherited harness/workspace, plus runtime from AMG_RUNTIME_ID
 *    when the process runs under a registered Runtime) and `launch_bound: true`.
 * 2. Transport lifetime: `session_shutdown` releases this process's endpoint.
 *    Shutdown, /new, fork and resume preserve the durable Session; finalization
 *    is an explicit gateway management or authoritative process-exit operation.
 * 3. Tools: fetch the tool definitions from GET /api/v1/tool-schemas — the single
 *    definition source — strip the bound harness/workspace (and runtime, when the
 *    process runs under AMG_RUNTIME_ID) out of amg_subscribe's new-session-setup,
 *    register them with Type.Unsafe, and proxy calls unchanged to
 *    POST /api/v1/tools/{name} with header X-AMG-Session-ID. Unreachable, non-OK,
 *    malformed or empty discovery fails initialization instead of falling back to a
 *    local spec set. The surface stays dynamic: a tool the gateway adds (an Inbox
 *    create tool, the Runtime directory) is registered without a local change.
 * 4. Credential: every request — registration, tool calls and the
 *    notification endpoint — carries the standard `Authorization: Bearer` value
 *    read from AMG_TOKEN_FILE. With no configured credential, the token returned by
 *    an Inbox creation result is adopted privately in memory for later calls and the
 *    endpoint is reattached so it uses it. The token never becomes a business tool
 *    argument, never replaces a configured credential, and an unreadable configured
 *    file fails the request closed instead of falling back to another identity.
 * 5. Notify injection: `GET /api/v1/sessions/{id}/endpoint` is the session's
 *    notification path — one persistent SSE stream the process holds, not a poll.
 *    The gateway writes a ready frame, then one `notification` frame per live
 *    signal, and a keepalive comment every 15 s; the stream is a live signal, so a
 *    reconnect never replays what it missed (the durable notification rows stay
 *    readable through the tools). Each injected message carries the event's own
 *    summary (title/body) plus its Event ID, and is sent into the live session
 *    with pi.sendMessage(...). The delivery class is read from the session at
 *    send time: an idle session is woken with `{ triggerTurn: true }`, the host
 *    path that starts a turn even while a user interrupt has set the host's
 *    auto-resume suppression — the host queues every `aside` in that state, so a
 *    notification after an Esc would otherwise sit unseen until the user typed
 *    again. A busy session keeps `{ deliverAs: "aside", triggerTurn: true }`,
 *    which leaves every foreground tool running, injects the message at its next
 *    step boundary, and ends a running interruptible `wait` instead of leaving the
 *    turn blocked. followUp cannot do that: `wait` races only owned jobs, IRC,
 *    services and its own 30-minute cap, so a queued follow-up would stay unseen
 *    until the turn ends. Only `wait` and `vibe` are interruptible, so no other
 *    tool is cut short.
 *    sendMessage returns void, so host acceptance is not observable
 *    from the extension: every event is recorded as attempted before the send, a
 *    synchronous failure and the receipt-less unknown outcome are logged
 *    truthfully, and neither is ever resent automatically.
 *    It runs for every session, including one hosted by a Runtime adapter, and
 *    never depends on the gateway injecting notifications over RPC. It never calls
 *    amg_open/amg_clear, so it never marks events seen or clears badges, and silent
 *    subscriptions stay silent. It removes amg_wait from the registered surface: in
 *    an extension-managed session this stream is the only wake path, and there is
 *    no pull call for the agent to make.
 * 6. Identity switch: `session_before_switch` detaches the departing identity's
 *    endpoint (generation bump plus stream abort) without ending its registration,
 *    then restarts it at once for the same still-current identity so a switch a
 *    handler cancels keeps its notification path. `session_switch` registers the
 *    incoming identity and starts only its endpoint. Every in-flight registration
 *    result, late endpoint frame and notification send is guarded by a
 *    generation/identity check plus a live read of ctx.sessionManager (the one
 *    live SessionManager instance the runner binds, so it reports the session
 *    current at call time): one session's signal can never be injected into
 *    another session's turn, and a notification dropped by a guard is never
 *    replayed.
 *
 * Tool ABI: ExtensionAPI.registerTool takes ToolDefinition with a required `label` and
 * `execute(toolCallId, params, signal, onUpdate, ctx)`. `toolCallId` is forwarded as the
 * HTTP `Idempotency-Key` header; tool arguments travel in `params` and are never polluted.
 */

import { readFileSync } from "node:fs";
import { Type } from "@sinclair/typebox";
import type { ExtensionAPI, ExtensionContext } from "@oh-my-pi/pi-coding-agent";
import {
  createInitialAttentionState,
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
  BADGE_QUERY_TIMEOUT_MS,
  normalizeGatewayUrl,
  createInitialSubscriptionContext,
  resetSubscriptionContextOnSessionChange,
  applySubscriptionList,
  failSubscriptionContext,
  selectSubscriptionContext,
  parseSubscriptionRecords,
  SUBSCRIPTION_CONTEXT_REFRESH_TIMEOUT_MS,
  SubscriptionRefresher,
} from "../shared/hints.js";
import { createEndpointOwnership, runSessionEndpoint, writeDebugLog, type EndpointOwnership } from "../shared/endpoint.js";
import { fetchToolSpecs, toolSchemaCachePath } from "../shared/tool_specs.js";
import { TurnEndHoldGate, bindTurnHoldLifecycle } from "../shared/turn_hold.js";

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
    throw new Error(
      `[AMG] AMG_TOKEN_FILE "${path}" could not be read: ${String(err)}`,
    );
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
  return adoptedCredential
    ? { Authorization: `Bearer ${adoptedCredential}` }
    : {};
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
    writeDebugLog(
      "[AMG] a second Inbox credential was returned; this session keeps the credential it already adopted. Set AMG_TOKEN_FILE to select the bearer explicitly.",
    );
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
function stripSetupObject(
  setup: Record<string, unknown>,
): Record<string, unknown> {
  const out: Record<string, unknown> = { ...setup };
  const props = out.properties;
  const boundKeys = ["harness", "workspace"];
  if (process.env.AMG_RUNTIME_ID) {
    boundKeys.push("runtime");
  }
  if (typeof props === "object" && props !== null && !Array.isArray(props)) {
    const kept: Record<string, unknown> = {
      ...(props as Record<string, unknown>),
    };
    for (const key of boundKeys) {
      delete kept[key];
    }
    out.properties = kept;
  }
  if (Array.isArray(out.required)) {
    out.required = out.required.filter((entry) => !boundKeys.includes(entry));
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
    if (
      key === "new-session-setup" &&
      typeof value === "object" &&
      value !== null &&
      !Array.isArray(value)
    ) {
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

export default async function amgExtension(pi: ExtensionAPI): Promise<void> {
  const rawGatewayUrl = process.env.AMG_URL;
  if (!rawGatewayUrl) {
    return;
  }

  const gatewayUrl =
    normalizeGatewayUrl(rawGatewayUrl) ?? rawGatewayUrl.replace(/\/+$/, "");
  // The behavior skill is installed by `amg setup` directly in
  // <agentDir>/skills, the directory this host scans. Nothing is registered
  // here: `resources_discover` is declared by the host but never emitted.
  const triggerId = process.env.AMG_TRIGGER_ID || "";
  // Stable Agent identity for this process. Seeded from AMG_AGENT_ID when
  // present, and captured from the gateway's authoritative registration
  // response on initial session_start (where the trigger or launch context
  // resolves the owner). Reused for every subsequent registration (/new, fork,
  // resume) so identity switches keep the exact same owner across the process.
  let resolvedOwnerId = process.env.AMG_AGENT_ID || "";

  let activeSessionId = "";
  let endpointStopped = false;
  let endpointRunning = false;
  let currentEndpointAbort: AbortController | null = null;
  const endpointOwnerships = new Map<string, EndpointOwnership>();
  // Monotonic attempt epoch. Every start is its own attempt, so a draining
  // attempt can never clear the running flag of the one that replaced it, even
  // within the same session generation.
  let endpointEpoch = 0;
  const shutdownAbort = new AbortController();
  // Generation of the process's AMG identity. Bumped on session_before_switch,
  // session_switch and session_shutdown; every async artifact (a registration
  // result, an endpoint frame, a notification send) records the generation it
  // belongs to and is dropped once the process has moved to a newer one.
  let sessionGeneration = 0;
  // The generation and session the running endpoint serves, so a repeated start
  // for the same identity is a no-op instead of a second stream.
  let endpointGeneration = -1;
  let endpointSessionId = "";
  // The most recent lifecycle ExtensionContext. The runner binds every context to
  // its one live SessionManager, so reading the session id through it at send
  // time reports the session that is actually current — the authoritative guard
  // before pi.sendMessage, which always targets the session current at send time.
  let liveCtx: ExtensionContext | null = null;
  // Attempt ledger shared by the endpoint and the agent's own amg_wait results, so
  // a notification is never attempted twice and the endpoint never echoes a wait
  // the agent already consumed. It records attempts, not host acceptance: the
  // SDK's sendMessage returns void, so acceptance is not observable here.
  const attemptedEventIDs = new Set<string>();
  const turnHold = new TurnEndHoldGate({
    provider: process.env.AMG_MODEL_PROVIDER,
    envOverride: process.env.AMG_TURN_HOLD_MS,
    log: writeDebugLog,
  });
  bindTurnHoldLifecycle(pi, turnHold);

  // Attention and unread hints state
  const attentionState = createInitialAttentionState();
  let currentBadgeAbort: AbortController | null = null;
  let badgeCheckerGeneration = -1;
  let badgeCheckerStopped = false;

  // Subscription responses remain bound to the session that requested them.
  const subscriptionState = createInitialSubscriptionContext();
  const subscriptionRefresher = new SubscriptionRefresher();

  const queryBadges = async (sessionId: string, gen: number): Promise<void> => {
    if (
      endpointStopped ||
      badgeCheckerStopped ||
      !sessionId ||
      gen !== sessionGeneration ||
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
        { sessionId, sessionGeneration: gen, badgeGeneration: reqBadgeGen },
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
      if (
        badgeAbort.signal.aborted ||
        endpointStopped ||
        badgeCheckerStopped ||
        shutdownAbort.signal.aborted
      ) {
        return;
      }
      if (
        sessionId !== activeSessionId ||
        gen !== sessionGeneration ||
        reqBadgeGen !== attentionState.badgeGeneration
      ) {
        return;
      }
      attentionState.snapshot = null;
      attentionState.badgeGeneration++;
      writeDebugLog(`[AMG] badge check failed, cleared snapshot: ${String(err)}`);
    }
  };

  // Read stored subscriptions within a bounded turn budget. Two context hooks
  // that describe the same session, generation and context generation share one
  // read instead of aborting each other, so neither can project the previous
  // list while the newest one is still in flight.
  const querySubscriptions = async (
    sessionId: string,
    gen: number,
    timeoutMs: number = BADGE_QUERY_TIMEOUT_MS,
  ): Promise<void> => {
    if (
      endpointStopped ||
      badgeCheckerStopped ||
      !sessionId ||
      gen !== sessionGeneration ||
      shutdownAbort.signal.aborted
    ) {
      return;
    }
    const request = {
      sessionId,
      sessionGeneration: gen,
      contextGeneration: subscriptionState.contextGeneration,
    };
    const read = subscriptionRefresher.run(request, async (signal) => {
      const liveState = (): {
        activeSessionId: string;
        sessionGeneration: number;
        aborted: boolean;
      } => ({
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
        const rawText = await callAmgTool(
          gatewayUrl,
          sessionId,
          "amg_subscriptions",
          {},
          combinedSignal,
        );
        const records = parseSubscriptionRecords(rawText);
        if (records === null) {
          if (
            failSubscriptionContext(
              subscriptionState,
              request,
              liveState(),
              "invalid subscription list",
            )
          ) {
            writeDebugLog("[AMG] subscription check failed: amg_subscriptions returned an invalid list");
          }
          return;
        }
        applySubscriptionList(subscriptionState, request, liveState(), records);
      } catch (err) {
        if (
          signal.aborted ||
          endpointStopped ||
          badgeCheckerStopped ||
          shutdownAbort.signal.aborted
        ) {
          return;
        }
        if (
          failSubscriptionContext(
            subscriptionState,
            request,
            liveState(),
            String(err),
          )
        ) {
          writeDebugLog(`[AMG] subscription check failed: ${String(err)}`);
        }
      }
    });
    await read.refresh.promise;
  };

  const startBadgeChecker = (sessionId: string, gen: number): void => {
    if (
      endpointStopped ||
      badgeCheckerStopped ||
      !sessionId ||
      gen !== sessionGeneration
    ) {
      return;
    }
    if (badgeCheckerGeneration === gen) {
      return;
    }
    badgeCheckerGeneration = gen;
    void (async () => {
      while (
        !endpointStopped &&
        !badgeCheckerStopped &&
        !shutdownAbort.signal.aborted &&
        gen === sessionGeneration &&
        sessionId === activeSessionId
      ) {
        try {
          await queryBadges(sessionId, gen);
        } catch {}
        if (
          endpointStopped ||
          badgeCheckerStopped ||
          shutdownAbort.signal.aborted ||
          gen !== sessionGeneration ||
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

  // Delivery class for one injected frame, read from the live session at send
  // time. A user interrupt sets the host's auto-resume suppression; in that state
  // the host queues every `aside` instead of starting a turn, so a notification
  // arriving after an Esc sat unseen until the user typed again. A bare
  // `triggerTurn` is the host path that starts the turn regardless of that
  // suppression; a busy session keeps `aside`, which lands at the next step
  // boundary and ends a running interruptible tool without cutting any other
  // foreground tool short.
  const injectionDelivery = (): { deliverAs?: "aside"; triggerTurn: true } =>
    typeof liveCtx?.isIdle === "function" && liveCtx.isIdle() === true
      ? { triggerTurn: true }
      : { deliverAs: "aside", triggerTurn: true };

  const isGenerationLive = (sessionId: string, gen: number): boolean =>
    gen === sessionGeneration &&
    sessionId === activeSessionId &&
    !!liveCtx &&
    liveCtx.sessionManager.getSessionId() === sessionId;

  const injectNotification = (
    notif: AmgNotification,
    sessionId: string,
    gen: number,
  ): void => {
    if (!isGenerationLive(sessionId, gen)) {
      return;
    }
    turnHold.schedule({
      isStillValid: () => isGenerationLive(sessionId, gen) && !attemptedEventIDs.has(notif.event_id),
      deliver: () => {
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
              details: {
                event_id: notif.event_id,
                app_id: notif.app_id,
                ...(notif.summary ? { summary: notif.summary } : {}),
              },
            },
            // The delivery class is read from the live session: an idle one is woken
            // with a bare triggerTurn, a busy one keeps aside. followUp cannot serve
            // either case: a follow-up only drains where the turn yields, so a
            // notification arriving while this session blocks a job in `wait` would
            // sit unseen for the wait's whole 30-minute cap.
            injectionDelivery(),
          );
          // The send returned without throwing, which is not acceptance: the SDK
          // exposes no receipt, so the outcome stays unknown.
          writeDebugLog(`[AMG] notification sent for event ${notif.event_id}; no acceptance receipt available, outcome unknown (never resent)`);
        } catch (err) {
          writeDebugLog(`[AMG] notification send failed for event ${notif.event_id}: ${String(err)} (not resent automatically)`);
        }
      },
    });
  };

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
    const hb = heartbeat as { generation?: unknown; challenge_id?: unknown };
    if (
      typeof hb.generation !== "string" ||
      typeof hb.challenge_id !== "string"
    ) {
      return;
    }
    void fetch(
      `${gatewayUrl}/api/v1/sessions/${encodeURIComponent(sessionId)}/endpoint/heartbeat`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-AMG-Session-ID": sessionId,
          ...authHeader(),
        },
        body: JSON.stringify({
          generation: hb.generation,
          challenge_id: hb.challenge_id,
        }),
        signal: shutdownAbort.signal,
      },
    )
      .then((res) => {
        if (res.ok) {
          return;
        }
        // The lease behind this stream is gone (an expired challenge or a
        // superseded generation). Nothing this stream receives can reach the
        // gateway again, so it is replaced by a fresh attach instead of being
        // left open and permanently unreachable for Task messages.
        writeDebugLog(`[AMG] endpoint heartbeat rejected (${res.status}), reattaching`);
        if (!endpointStopped && gen === sessionGeneration) {
          startEndpoint(sessionId, gen, true);
        }
      })
      .catch((err) => {
        writeDebugLog(`[AMG] endpoint heartbeat acknowledgement failed: ${String(err)}`);
      });
  };

  const injectTaskMessage = (
    message: unknown,
    sessionId: string,
    gen: number,
  ): void => {
    if (gen !== sessionGeneration || sessionId !== activeSessionId) {
      return;
    }
    if (!liveCtx || liveCtx.sessionManager.getSessionId() !== sessionId) {
      return;
    }
    if (!message || typeof message !== "object") {
      return;
    }
    const frame = message as {
      event_id?: unknown;
      task_id?: unknown;
      from?: unknown;
      reply_to?: unknown;
      content?: unknown;
    };
    if (
      typeof frame.event_id !== "string" ||
      typeof frame.content !== "string"
    ) {
      return;
    }
    const eventId = frame.event_id;
    const from =
      typeof frame.from === "string" ? frame.from : "unknown participant";
    const reply =
      typeof frame.reply_to === "string"
        ? frame.reply_to
        : "agent://@amg/unknown";
    turnHold.schedule({
      isStillValid: () => isGenerationLive(sessionId, gen) && !attemptedEventIDs.has(eventId),
      deliver: () => {
        attemptedEventIDs.add(eventId);
        // Full content, not a summary: the durable frame is the message. The send
        // carries no host receipt, so success here never claims the model read it.
        try {
          pi.sendMessage(
            {
              customType: "amg-task-message",
              content: `[AMG task message] task ${String(frame.task_id)} from ${from} (reply ${reply})\n\n${frame.content}`,
              display: true,
              details: {
                event_id: eventId,
                task_id: frame.task_id,
                from: frame.from,
                reply_to: frame.reply_to,
              },
            },
            injectionDelivery(),
          );
        } catch (err) {
          writeDebugLog(`[AMG] task message injection failed for event ${eventId}: ${String(err)} (never resent)`);
        }
      },
    });
  };

  const injectControl = (
    control: unknown,
    sessionId: string,
    gen: number,
  ): void => {
    if (gen !== sessionGeneration || sessionId !== activeSessionId) {
      return;
    }
    if (!control || typeof control !== "object") {
      return;
    }
    const frame = control as { task_id?: unknown; kind?: unknown };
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
        injectionDelivery(),
      );
    } catch (err) {
      writeDebugLog(`[AMG] task control injection failed: ${String(err)}`);
    }
  };

  const startEndpoint = (
    sessionId: string,
    gen: number,
    force = false,
  ): void => {
    if (endpointStopped || !sessionId || gen !== sessionGeneration) {
      return;
    }
    if (
      !force &&
      endpointRunning &&
      endpointGeneration === gen &&
      endpointSessionId === sessionId
    ) {
      return;
    }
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
    let ownership = endpointOwnerships.get(sessionId);
    if (!ownership) {
      ownership = createEndpointOwnership();
      endpointOwnerships.set(sessionId, ownership);
    }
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
          onTaskMessage: (message) =>
            injectTaskMessage(message, sessionId, gen),
          onControl: (control) => injectControl(control, sessionId, gen),
          onHeartbeat: (heartbeat) =>
            acknowledgeHeartbeat(heartbeat, sessionId, gen),
          log: (message) => writeDebugLog(`[AMG] ${message}`),
        });
        if (
          result.reason === "rejected" &&
          !endpointStopped &&
          gen === sessionGeneration
        ) {
          writeDebugLog(`[AMG] notification endpoint rejected (${result.status ?? "unknown"}), stopping`);
        }
      } catch (err) {
        if (
          endpointStopped ||
          gen !== sessionGeneration ||
          shutdownAbort.signal.aborted
        ) {
          return;
        }
        writeDebugLog(`[AMG] notification endpoint failed: ${String(err)}`);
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

  // Registration plus listener start for the identity that is current now. The
  // launch facts are identical for every identity this process hosts; only the
  // session UUID changes. The one-shot trigger association (AMG_TRIGGER_ID) is
  // sent by the initial session's registration only: the gateway binds it to
  // that first authoritative session, so a session_switch re-registration —
  // including a resume of the initial session — must never resend it or replace
  // the existing fact.
  const registerAndListen = async (
    ctx: ExtensionContext,
    isInitial: boolean,
  ): Promise<void> => {
    liveCtx = ctx;
    const sessionId = ctx.sessionManager.getSessionId();
    const gen = sessionGeneration;
    activeSessionId = sessionId;
    const cwd = process.env.AMG_WORKSPACE || ctx.cwd || process.cwd();

    try {
      const res = await fetch(`${gatewayUrl}/api/v1/sessions`, {
        method: "POST",
        headers: { "Content-Type": "application/json", ...authHeader() },
        body: JSON.stringify({
          id: sessionId,
          kind: "session",
          title: `OMP Session ${sessionId.slice(0, 8)}`,
          harness: "omp",
          workspace: cwd,
          status: "active",
          connected: true,
          trigger_id: isInitial ? triggerId || undefined : undefined,
          owner_id: resolvedOwnerId || undefined,
          launch_settings: {
            harness: "omp",
            workspace: cwd,
            ...(process.env.AMG_RUNTIME_ID
              ? { runtime: process.env.AMG_RUNTIME_ID }
              : {}),
          },
          launch_bound: true,
        }),
      });
      if (!res.ok) {
        const body = await res.text().catch(() => "");
        if (
          gen !== sessionGeneration ||
          sessionId !== ctx.sessionManager.getSessionId()
        ) {
          return;
        }
        writeDebugLog(`[AMG] Failed to register session: ${res.status} ${body}`);
        return;
      }
      const payload: unknown = await res.json().catch(() => null);
      if (
        gen !== sessionGeneration ||
        sessionId !== ctx.sessionManager.getSessionId()
      ) {
        return;
      }
      if (payload && typeof payload === "object" && "owner_id" in payload) {
        const rawOwner = payload.owner_id;
        if (typeof rawOwner === "string" && rawOwner.trim() !== "") {
          resolvedOwnerId = rawOwner.trim();
        }
      }
    } catch (err) {
      if (
        gen !== sessionGeneration ||
        sessionId !== ctx.sessionManager.getSessionId()
      ) {
        return;
      }
      writeDebugLog(`[AMG] Error during session registration: ${String(err)}`);
      return;
    }

    startEndpoint(sessionId, gen);
    startBadgeChecker(sessionId, gen);
    const report = buildLocalCapabilitiesReport(true, "aside");
    writeDebugLog(`[AMG] session ${sessionId} registered: query="${report.query}", hint="${report.hint}", notification="${report.notification}"`);
  };

  // 1. Session Start Hook — first registration of the process's initial identity.
  // This is the only registration that carries the one-shot trigger association.
  pi.on("session_start", async (_event, ctx: ExtensionContext) => {
    await registerAndListen(ctx, true);
    installNativeWrappers();
  });

  // Identity switch, phase 1: detach the departing identity's endpoint before the
  // host swaps its session file. The generation bump makes every in-flight frame
  // and registration result of the departing identity drop instead of being
  // replayed into the incoming one, and the stream abort stops the request early.
  // The departing session is never ended here: /new, fork and resume all keep it
  // resumable, so switching away only disconnects it. The endpoint restarts at
  // once for the same, still-current identity so a switch some handler cancels
  // leaves the notification path alive; if the switch proceeds, the send-time
  // identity guard and the session_switch handler supersede it.
  pi.on("session_before_switch", async (_event, ctx: ExtensionContext) => {
    sessionGeneration++;
    turnHold.cancel("session_before_switch");
    resetAttentionOnSessionChange(attentionState);
    resetSubscriptionContextOnSessionChange(subscriptionState);
    const sessionId = ctx.sessionManager.getSessionId();
    const gen = sessionGeneration;
    if (currentBadgeAbort) {
      currentBadgeAbort.abort("session_before_switch");
      currentBadgeAbort = null;
    }
    subscriptionRefresher.abort("session_before_switch");
    if (currentEndpointAbort) {
      currentEndpointAbort.abort("session_before_switch");
    }
    startEndpoint(sessionId, gen);
    startBadgeChecker(sessionId, gen);
  });

  // Identity switch, phase 2: the host completed the swap (reason "new", "fork"
  // or "resume" — session_start is never re-fired for an identity switch).
  // Rebind: register the now-current session under the same immutable launch
  // facts (runtime, harness, workspace, owner) and start only its endpoint; any
  // attempt still serving a departed generation exits on this bump. Old signals
  // are not replayed: the shared attempt ledger keeps every event this process
  // already consumed, the stream carries no cursor, and the trigger association
  // is never resent.
  pi.on("session_switch", async (_event, ctx: ExtensionContext) => {
    sessionGeneration++;
    turnHold.cancel("session_switch");
    resetAttentionOnSessionChange(attentionState);
    resetSubscriptionContextOnSessionChange(subscriptionState);
    if (currentBadgeAbort) {
      currentBadgeAbort.abort("session_switch");
      currentBadgeAbort = null;
    }
    subscriptionRefresher.abort("session_switch");
    // The departing identity's endpoint must stop even when registering the
    // incoming session fails or hangs; otherwise its reconnects keep a
    // switched-away session looking reachable.
    if (currentEndpointAbort) {
      currentEndpointAbort.abort("session_switch");
      currentEndpointAbort = null;
    }
    await registerAndListen(ctx, false);
  });

  // Harness shutdown releases this process's transport. Durable finalization
  // remains an explicit gateway management/process-exit operation.
  pi.on("session_shutdown", async (_event, ctx: ExtensionContext) => {
    liveCtx = ctx;
    endpointStopped = true;
    badgeCheckerStopped = true;
    sessionGeneration++;
    turnHold.cancel("shutdown");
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
  });
  pi.on("context", async (event, ctx: ExtensionContext) => {
    liveCtx = ctx;
    if (ctx.sessionManager.getSessionId() !== activeSessionId) {
      return;
    }
    if (!canAttachUnreadContext(event.messages)) {
      return;
    }
    const contextSessionId = activeSessionId;
    const contextSessionGeneration = sessionGeneration;
    await querySubscriptions(
      contextSessionId,
      contextSessionGeneration,
      SUBSCRIPTION_CONTEXT_REFRESH_TIMEOUT_MS,
    );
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
    // The subscription block is not throttled like the weak unread hint: it is
    // the turn's starting picture of what this session is watching. An empty
    // projection adds nothing; a failed one adds the unavailable notice.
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
      messages: attachContextBlocks(event.messages, blocks),
    };
  });

  // Native same-name wrappers. OMP registers its own `task` and `write` before
  // the extension surface is used; re-registering the same name preserves the
  // native schema and lets a local call delegate to the unwrapped native tool.
  let nativeWrappersInstalled = false;
  // A re-registered built-in delegates through the host's
  // `invokeTool(params, options?)`: the native tool name is implicit (always this
  // wrapper's own name), so a first argument naming the tool would be sent as the
  // parameters and the real call would be lost.
  const invokeNative = async (
    ctx: unknown,
    params: unknown,
    signal: AbortSignal | undefined,
  ): Promise<unknown> => {
    if (!ctx || typeof ctx !== "object" || !("invokeTool" in ctx)) {
      throw new Error(
        "this OMP host exposes no native delegation for a re-registered built-in tool",
      );
    }
    const delegate = ctx.invokeTool;
    if (typeof delegate !== "function") {
      throw new Error(
        "this OMP host exposes no native delegation for a re-registered built-in tool",
      );
    }
    const args: Record<string, unknown> =
      params && typeof params === "object"
        ? (params as Record<string, unknown>)
        : {};
    return await delegate.call(ctx, args, { signal });
  };
  const installNativeWrappers = (): void => {
    if (nativeWrappersInstalled) {
      return;
    }
    nativeWrappersInstalled = true;
    const all = ((
      pi as unknown as { getAllTools?: () => unknown[] }
    ).getAllTools?.() ?? []) as Array<{
      name?: string;
      description?: string;
      parameters?: unknown;
      inputSchema?: unknown;
    }>;
    const schemaOf = (tool: {
      parameters?: unknown;
      inputSchema?: unknown;
    }): unknown =>
      tool.parameters ?? tool.inputSchema ?? { type: "object", properties: {} };
    const nativeTask = all.find((tool) => tool.name === "task");
    if (nativeTask) {
      pi.registerTool({
        name: "task",
        label: "task",
        description: `${nativeTask.description ?? "Delegate work"}. Remote target: agent="amg:<owner_id>" (or one task item with that agent) dispatches one AMG task to a registered remote Agent profile; local tasks delegate unchanged.`,
        parameters: Type.Unsafe(schemaOf(nativeTask)),
        async execute(toolCallId, params, signal, _onUpdate, ctx) {
          const p = (params ?? {}) as Record<string, unknown>;
          const items = Array.isArray(p.tasks)
            ? (p.tasks as Array<Record<string, unknown>>)
            : [];
          const remoteItems = items.filter(
            (item) =>
              typeof item.agent === "string" && item.agent.startsWith("amg:"),
          );
          const flatRemote =
            typeof p.agent === "string" && p.agent.startsWith("amg:");
          const anyRemote = flatRemote || remoteItems.length > 0;
          if (!anyRemote) {
            return await invokeNative(ctx, params, signal);
          }
          if (
            items.length > 0 &&
            (items.length !== 1 || remoteItems.length !== 1)
          ) {
            throw new Error(
              "remote AMG tasks accept exactly one batch item and no local/remote mix",
            );
          }
          const item = items.length > 0 ? items[0] : p;
          for (const key of [
            "outputSchema",
            "schemaMode",
            "tools",
            "isolated",
            "effort",
          ]) {
            if (key in item) {
              throw new Error(`remote AMG tasks do not support ${key}`);
            }
          }
          if (
            typeof item.agent !== "string" ||
            !item.agent.startsWith("amg:")
          ) {
            throw new Error('remote AMG task needs agent="amg:<owner_id>"');
          }
          const ownerID = item.agent.slice("amg:".length).trim();
          if (!ownerID) {
            throw new Error("remote AMG task agent must name an owner id");
          }
          const rawTask =
            typeof item.task === "string"
              ? item.task
              : typeof item.prompt === "string"
                ? item.prompt
                : "";
          if (!rawTask.trim()) {
            throw new Error("remote AMG task requires a task instruction");
          }
          const parts = [rawTask];
          // The batch schema carries one shared `context` beside `tasks`, not on
          // each item: it is the background prepended to every assignment.
          const sharedContext =
            typeof p.context === "string" ? p.context.trim() : "";
          if (sharedContext) {
            parts.push(`Context:\n${sharedContext}`);
          }
          if (
            typeof item.solutionSpace === "string" &&
            item.solutionSpace.trim()
          ) {
            parts.push(`Solution space (advisory):\n${item.solutionSpace}`);
          }
          const payload: Record<string, unknown> = {
            receiver: `agent:${ownerID}`,
            instruction: parts.join("\n\n"),
          };
          if (typeof item.name === "string" && item.name.trim()) {
            payload.title = item.name;
          }
          if (typeof item.deadline === "string" && item.deadline.trim()) {
            payload.deadline = item.deadline;
          }
          const sessionId = ctx.sessionManager.getSessionId();
          const rawText = await callAmgTool(
            gatewayUrl,
            sessionId,
            "amg_task_create",
            payload,
            signal,
            toolCallId,
          );
          return {
            content: [{ type: "text" as const, text: rawText }],
            details: { tool: "task", remote: true, ok: true },
          };
        },
      });
    }
    const nativeWrite = all.find((tool) => tool.name === "write");
    if (nativeWrite) {
      pi.registerTool({
        name: "write",
        label: "write",
        description: `${nativeWrite.description ?? "Write a file"}. A path of agent://@amg/<task_id> sends a task-scoped message through the participant-checked Task API; every other path delegates to the native write tool.`,
        parameters: Type.Unsafe(schemaOf(nativeWrite)),
        async execute(toolCallId, params, signal, _onUpdate, ctx) {
          const p = (params ?? {}) as Record<string, unknown>;
          const target =
            typeof p.path === "string"
              ? p.path
              : typeof p.file_path === "string"
                ? p.file_path
                : "";
          if (target.startsWith("agent://@amg/")) {
            const taskID = target.slice("agent://@amg/".length).trim();
            if (!taskID) {
              throw new Error("agent://@amg/ requires a task id");
            }
            const content = typeof p.content === "string" ? p.content : "";
            if (!content.trim()) {
              throw new Error("a task message needs content");
            }
            const sessionId = ctx.sessionManager.getSessionId();
            const rawText = await callAmgTool(
              gatewayUrl,
              sessionId,
              "amg_task_message",
              { task_id: taskID, content },
              signal,
              toolCallId,
            );
            return {
              content: [{ type: "text" as const, text: rawText }],
              details: { tool: "write", task_message: true, ok: true },
            };
          }
          return await invokeNative(ctx, params, signal);
        },
      });
    }
  };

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
      onStale: (err) => {
        writeDebugLog(`[AMG] tool schema discovery used the cached catalog: ${String(err)}`);
      },
    }))
      .filter((spec) => spec.name !== "amg_wait")
      .map((spec) =>
        spec.name === "amg_subscribe"
          ? {
              ...spec,
              inputSchema: stripBoundLaunchFields(spec.inputSchema) as Record<
                string,
                unknown
              >,
            }
          : spec,
      );
  } catch (err) {
    throw new Error(
      `[AMG] tool schema discovery failed (${schemaUrl}): ${err instanceof Error ? err.message : String(err)}`,
    );
  }

  for (const spec of toolSpecs) {
    pi.registerTool({
      name: spec.name,
      label: spec.name,
      description: spec.description,
      parameters: Type.Unsafe(spec.inputSchema),
      // Tool ABI: (toolCallId, params, signal, onUpdate, ctx). `params` is the
      // tool arguments object. `toolCallId` travels upstream via Idempotency-Key header.
      async execute(toolCallId, params, signal, _onUpdate, ctx) {
        // Schema validation already ran; the SDK hands the validated argument
        // object here as the second parameter, and it is forwarded to the gateway
        // unchanged: a new-session snapshot resolves harness/workspace from this
        // session's registration, so an override is rejected there, not scrubbed.
        // Identity: capture the invoking session's id once from the live context
        // and use it for the whole call. The gateway request therefore always
        // carries the identity of the session that invoked the tool, consistently
        // across the await — a switch mid-call cannot retarget it at another
        // session, and no mutable id is re-read after the fact.
        const sessionId = ctx.sessionManager.getSessionId();
        const callGen = sessionGeneration;
        const callSessionId = sessionId;
        try {
          const rawText = await callAmgTool(
            gatewayUrl,
            sessionId,
            spec.name,
            params as Record<string, unknown>,
            signal,
            toolCallId,
          );
          let parsed: unknown = null;
          try {
            parsed = JSON.parse(rawText);
          } catch {}
          // Record ids the agent consumed through its own wait, so the
          // endpoint does not attempt to inject the same notification again.
          if (spec.name === "amg_wait" && isNotification(parsed)) {
            attemptedEventIDs.add(parsed.event_id);
          }
          // The Inbox creation result carries the receiver token; adopt it
          // privately for this process's own requests.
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
            void queryBadges(callSessionId, sessionGeneration);
          }
          return {
            content: [
              {
                type: "text" as const,
                text: rawText,
              },
            ],
            details: { tool: spec.name, ok: true },
          };
        } catch (err) {
          return {
            content: [{ type: "text" as const, text: String(err) }],
            details: { tool: spec.name, ok: false },
            isError: true,
          };
        }
      },
    });
  }
}
