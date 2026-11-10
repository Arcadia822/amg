/**
 * Tool schema discovery for the shipped OMP/Pi extensions.
 *
 * GET /api/v1/tool-schemas is the single source of tool definitions, so a
 * session must not start with a tool surface the gateway never defined. It is
 * also a large answer served over a trusted-but-not-local network: a Tailscale
 * hub can take several seconds to return it, and an intermediary can fail one
 * attempt with a 5xx while the gateway itself is healthy.
 *
 * A 1.5s single-attempt bound made every remote session fail at startup. Each
 * attempt now gets a 15s bound, and one transient failure (transport/timeout,
 * 429 or 5xx) is retried. A 4xx decision and an empty or malformed answer stay
 * terminal, exactly as before.
 */

export const TOOL_SCHEMA_TIMEOUT_MS = 15_000;
export const TOOL_SCHEMA_ATTEMPTS = 2;
export const TOOL_SCHEMA_RETRY_DELAY_MS = 250;

export interface ToolSchemaSpec {
	name: string;
	description: string;
	inputSchema: Record<string, unknown>;
}

export type ToolSchemaFetch = (
	url: string,
	init: RequestInit,
) => Promise<Response>;

export interface ToolSchemaFetchOptions {
	/** Per-attempt bound; defaults to TOOL_SCHEMA_TIMEOUT_MS. */
	timeoutMs?: number;
	/** Total attempts, including the first; defaults to TOOL_SCHEMA_ATTEMPTS. */
	attempts?: number;
	retryDelayMs?: number;
	/** Injected by tests. */
	fetchImpl?: ToolSchemaFetch;
	/** Injected by tests, so no real timer is needed to drive an abort. */
	timeoutSignal?: (timeoutMs: number) => AbortSignal;
	/** Injected by tests. */
	sleep?: (ms: number) => Promise<void>;
}

function defaultSleep(ms: number): Promise<void> {
	const { promise, resolve } = Promise.withResolvers<void>();
	setTimeout(resolve, ms);
	return promise;
}

function asError(err: unknown): Error {
	return err instanceof Error ? err : new Error(String(err));
}

/** A gateway or intermediary failing, as opposed to a decision it made. */
function isRetryableStatus(status: number): boolean {
	return status === 429 || status >= 500;
}

/**
 * Fetch and validate the gateway's tool definitions. Throws with the last
 * transport/HTTP failure, or with a terminal validation error, so the caller
 * can wrap it with its own diagnostic prefix.
 */
export async function fetchToolSpecs(
	url: string,
	options: ToolSchemaFetchOptions = {},
): Promise<ToolSchemaSpec[]> {
	const timeoutMs = options.timeoutMs ?? TOOL_SCHEMA_TIMEOUT_MS;
	const attempts = Math.max(1, options.attempts ?? TOOL_SCHEMA_ATTEMPTS);
	const retryDelayMs = options.retryDelayMs ?? TOOL_SCHEMA_RETRY_DELAY_MS;
	const fetchImpl = options.fetchImpl ?? fetch;
	const timeoutSignal = options.timeoutSignal ?? AbortSignal.timeout;
	const sleep = options.sleep ?? defaultSleep;

	let lastError: Error | undefined;
	for (let attempt = 1; attempt <= attempts; attempt++) {
		let res: Response;
		try {
			res = await fetchImpl(url, {
				signal: timeoutSignal(timeoutMs),
			});
		} catch (err) {
			lastError = asError(err);
			if (attempt === attempts) {
				break;
			}
			await sleep(retryDelayMs);
			continue;
		}

		if (!res.ok) {
			lastError = new Error(`HTTP ${res.status}`);
			if (!isRetryableStatus(res.status) || attempt === attempts) {
				throw lastError;
			}
			await sleep(retryDelayMs);
			continue;
		}

		let fetched: unknown;
		try {
			fetched = await res.json();
		} catch (err) {
			throw new Error(`invalid tool schema JSON: ${asError(err).message}`);
		}
		if (!Array.isArray(fetched) || fetched.length === 0) {
			throw new Error("the endpoint returned no tool definitions");
		}
		return fetched as ToolSchemaSpec[];
	}

	throw lastError ?? new Error("tool schema discovery exhausted");
}
