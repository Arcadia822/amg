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
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";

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
	/** Cache file that holds the last catalog served, for ETag revalidation. */
	cachePath?: string;
	/** Serve the cached catalog when every attempt fails; defaults to false. */
	allowStale?: boolean;
	/** Reported once when a stale catalog was served instead of a live answer. */
	onStale?: (err: Error) => void;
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
 *
 * With a cachePath the answer is revalidated by ETag instead of re-downloaded:
 * a warm session costs one round trip, and `allowStale` lets a session start
 * from the catalog the gateway last served when the link itself is down.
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
	const cache = options.cachePath ? readCache(options.cachePath) : undefined;
	const headers: Record<string, string> = {};
	if (cache) {
		headers["If-None-Match"] = cache.etag;
	}

	let lastError: Error | undefined;
	for (let attempt = 1; attempt <= attempts; attempt++) {
		let res: Response;
		try {
			res = await fetchImpl(url, {
				signal: timeoutSignal(timeoutMs),
				headers,
			});
		} catch (err) {
			lastError = asError(err);
			if (attempt === attempts) {
				break;
			}
			await sleep(retryDelayMs);
			continue;
		}

		if (res.status === 304) {
			if (cache) {
				return cache.specs;
			}
			throw new Error("HTTP 304 without a cached tool schema");
		}

		if (!res.ok) {
			lastError = new Error(`HTTP ${res.status}`);
			if (!isRetryableStatus(res.status)) {
				throw lastError;
			}
			if (attempt === attempts) {
				break;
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
		if (!isToolSchemaSpecs(fetched)) {
			throw new Error("the endpoint returned no tool definitions");
		}
		if (options.cachePath) {
			writeCache(options.cachePath, {
				etag: res.headers.get("etag") ?? "",
				specs: fetched,
			});
		}
		return fetched;
	}

	const failure = lastError ?? new Error("tool schema discovery exhausted");
	if (options.allowStale && cache) {
		options.onStale?.(failure);
		return cache.specs;
	}
	throw failure;
}

/** Where a session keeps the catalog the gateway last served it. */
export function toolSchemaCachePath(gatewayUrl: string): string {
	const home = process.env.HOME || process.env.USERPROFILE || "";
	const base = join(home, ".amg", "cache");
	const digest = createHash("sha256").update(gatewayUrl).digest("hex").slice(0, 16);
	return join(base, `tool-schemas-${digest}.json`);
}

interface ToolSchemaCacheEntry {
	etag: string;
	specs: ToolSchemaSpec[];
}

function isToolSchemaSpecs(value: unknown): value is ToolSchemaSpec[] {
	return (
		Array.isArray(value) &&
		value.length > 0 &&
		value.every((item) => {
			const spec = item as Partial<ToolSchemaSpec> | null;
			return (
				!!spec &&
				typeof spec.name === "string" &&
				spec.name !== "" &&
				typeof spec.description === "string" &&
				typeof spec.inputSchema === "object" &&
				spec.inputSchema !== null
			);
		})
	);
}

function readCache(cachePath: string): ToolSchemaCacheEntry | undefined {
	try {
		const parsed = JSON.parse(readFileSync(cachePath, "utf8")) as Partial<ToolSchemaCacheEntry> | null;
		if (typeof parsed?.etag === "string" && isToolSchemaSpecs(parsed.specs)) {
			return { etag: parsed.etag, specs: parsed.specs };
		}
	} catch {
		// A missing, unreadable or stale-format cache is the same as no cache.
	}
	return undefined;
}

function writeCache(cachePath: string, entry: ToolSchemaCacheEntry): void {
	try {
		mkdirSync(dirname(cachePath), { recursive: true });
		const scratch = `${cachePath}.${process.pid}.tmp`;
		writeFileSync(scratch, JSON.stringify(entry), { mode: 0o600 });
		renameSync(scratch, cachePath);
	} catch {
		// Caching is an optimization: an unwritable home must not fail discovery.
	}
}
