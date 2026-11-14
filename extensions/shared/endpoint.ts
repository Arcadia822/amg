/**
 * Persistent session endpoint client.
 *
 * One `GET /api/v1/sessions/{id}/endpoint` stream per live session is the
 * session's notification path: the gateway writes a `ready` frame, then one
 * `notification` frame per live signal, and a `: keepalive` comment every 15 s.
 * The stream is a live signal, not a log — a reconnect never replays what it
 * missed, and the durable notification rows stay readable through the tools.
 *
 * Failure policy, matching the gateway's own rules:
 * - A 4xx answer is a real decision (unknown, ended, or mismatched session, or a
 *   credential that does not authorize it): stop instead of retrying.
 * - A 5xx answer or a transport error is the gateway or an intermediary failing:
 *   reconnect after the retry delay.
 * - A normally ended stream is retried with the retained ownership claim. The
 *   current owner can reconnect after a disconnect or hub restart; an ended
 *   session or superseded claim is rejected on the next attach.
 * - Aborting the caller's signal stops everything at once.
 */

import { randomUUID } from "node:crypto";
import { appendFileSync, mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { SseParser, type SseFrame } from "./sse.js";

/** Optional receiver diagnostics; logging must never write to the host terminal. */
export function writeDebugLog(message: string): void {
  const file = process.env.AMG_DEBUG_LOG_FILE?.trim();
  if (!file) return;
  try {
    mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
    appendFileSync(
      file,
      JSON.stringify({ timestamp: new Date().toISOString(), message }) + "\n",
      { encoding: "utf8", mode: 0o600 },
    );
  } catch {
    // Debug output is best-effort: do not interrupt delivery or fall back to stdout.
  }
}

export type EndpointFetch = (
  url: string,
  init: RequestInit,
) => Promise<Response>;

export interface EndpointOwnership {
  readonly claim: string;
  generation: string;
}

export function createEndpointOwnership(): EndpointOwnership {
  return { claim: randomUUID(), generation: "" };
}

export interface EndpointOptions {
  /** Gateway base URL without a trailing slash. */
  gatewayUrl: string;
  /** Session whose endpoint this client holds. */
  sessionId: string;
  /**
   * Headers for one attempt. It is a function, not a value, so a rotated
   * credential file is re-read on every reconnect instead of being frozen into
   * the first request.
   */
  headers: () => Record<string, string>;
  /** Stops the stream and any pending retry. */
  signal: AbortSignal;
  /** Receives each parsed `notification` payload. */
  onNotification: (notification: unknown) => void;
  /** Receives each parsed `task_message` payload. */
  onTaskMessage?: (message: unknown) => void;
  /** Receives each parsed `control` payload. */
  onControl?: (control: unknown) => void;
  /** Receives each `heartbeat` payload. The caller acknowledges it. */
  onHeartbeat?: (heartbeat: unknown) => void;
  /** Retain across explicit restarts so uncertain attaches cannot become takeovers. */
  ownership?: EndpointOwnership;
  /** Diagnostic line, event ids only — never a token or message content. */
  log?: (message: string) => void;
  /** Delay before reconnecting after a 5xx, a transport error or a normal end. */
  retryDelayMs?: number;
  /** Injected by tests. */
  fetchImpl?: EndpointFetch;
}

export type EndpointStopReason = "aborted" | "rejected";

export interface EndpointResult {
  reason: EndpointStopReason;
  /** HTTP status of the answer that stopped the stream, when there was one. */
  status?: number;
}

const DEFAULT_RETRY_DELAY_MS = 1000;

/**
 * Hold the session endpoint until the caller aborts or the gateway rejects the
 * attach. It resolves only when the stream is over; a live stream never returns.
 */
export async function runSessionEndpoint(
  options: EndpointOptions,
): Promise<EndpointResult> {
  const { gatewayUrl, sessionId, signal, onNotification } = options;
  const headers = options.headers;
  const log = options.log ?? (() => {});
  const retryDelayMs = options.retryDelayMs ?? DEFAULT_RETRY_DELAY_MS;
  const fetchImpl = options.fetchImpl ?? fetch;
  const url = `${gatewayUrl}/api/v1/sessions/${encodeURIComponent(sessionId)}/endpoint`;
  const ownership = options.ownership ?? createEndpointOwnership();
  const claim = ownership.claim;
  while (!signal.aborted) {
    try {
      const response = await fetchImpl(url, {
        method: "GET",
        headers: {
          ...headers(),
          "X-AMG-Session-ID": sessionId,
          Accept: "text/event-stream",
          "X-AMG-Endpoint-Claim": claim,
          ...(ownership.generation ? { "X-AMG-Endpoint-Generation": ownership.generation } : {}),
        },
        signal,
      });
      if (!response.ok) {
        // Release the connection either way; a bodyless answer (204, or a
        // transport that dropped it) has nothing to drain.
        if (response.body) {
          await response.body.cancel().catch(() => {});
        }
        if (response.status < 500) {
          log(`endpoint attach rejected (${response.status}), stopping`);
          return { reason: "rejected", status: response.status };
        }
        throw new Error(`HTTP ${response.status}`);
      }
      const generation = response.headers.get("X-AMG-Endpoint-Generation") || "";
      if (signal.aborted) {
        await response.body?.cancel().catch(() => {});
        break;
      }
      if (generation) ownership.generation = generation;
      if (!response.body) {
        throw new Error("the endpoint response carried no body");
      }
      await readStream(response.body, signal, options, log);
      if (signal.aborted) {
        break;
      }
      log("endpoint stream ended, reconnecting");
    } catch (err) {
      if (signal.aborted) {
        break;
      }
      log(`endpoint transport error, reconnecting: ${describe(err)}`);
    }
    await sleep(retryDelayMs, signal);
  }
  return { reason: "aborted" };
}

/** Read frames off one response body until it ends or the caller aborts. */
async function readStream(
  body: ReadableStream<Uint8Array>,
  signal: AbortSignal,
  options: EndpointOptions,
  log: (message: string) => void,
): Promise<void> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const parser = new SseParser();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        return;
      }
      if (!value || value.length === 0) {
        continue;
      }
      for (const frame of parser.push(
        decoder.decode(value, { stream: true }),
      )) {
        handleFrame(frame, options, log);
      }
    }
  } finally {
    if (!signal.aborted) {
      await reader.cancel().catch(() => {});
    }
  }
}

/** One parsed frame. Each live frame kind reaches its own typed callback. */
function handleFrame(
  frame: SseFrame,
  options: EndpointOptions,
  log: (message: string) => void,
): void {
  if (frame.event === "ready") {
    log("endpoint attached");
    return;
  }
  if (frame.data === "") {
    return;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(frame.data);
  } catch {
    // One malformed frame is dropped; the row stays durable and the stream
    // keeps serving later frames.
    log(`dropped a ${frame.event || "keepalive"} frame that was not JSON`);
    return;
  }
  switch (frame.event) {
    case "notification":
      options.onNotification(parsed);
      return;
    case "task_message":
      options.onTaskMessage?.(parsed);
      return;
    case "control":
      options.onControl?.(parsed);
      return;
    case "heartbeat":
      options.onHeartbeat?.(parsed);
      return;
    default:
      return;
  }
}

/** Sleep, resolving early when the caller aborts. */
function sleep(ms: number, signal: AbortSignal): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  if (signal.aborted) {
    resolve();
    return promise;
  }
  const timer = setTimeout(() => {
    signal.removeEventListener("abort", finish);
    resolve();
  }, ms);
  const finish = () => {
    clearTimeout(timer);
    resolve();
  };
  signal.addEventListener("abort", finish, { once: true });
  // Re-check after subscribing: an abort that landed between the first check
  // and addEventListener would otherwise leave the retry sleeping.
  if (signal.aborted) {
    finish();
  }
  return promise;
}

function describe(err: unknown): string {
  if (err instanceof Error) {
    return err.message;
  }
  return String(err);
}
