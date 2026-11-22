export const PROVIDER_HOLD_DEFAULTS_MS: Readonly<Record<string, number>> = Object.freeze({
  anthropic: 350,
  claude: 350,
  openai: 250,
  codex: 250,
  google: 300,
  gemini: 300,
  default: 200,
});

export const DEFAULT_MAX_HOLD_MS = 2000;
export const MAX_CONFIGURED_HOLD_MS = 5000;

export interface TurnHoldStats {
  heldCount: number;
  flushedCount: number;
  droppedStaleCount: number;
  maxHoldFlushes: number;
  provider: string;
  holdMs: number;
  pendingCount: number;
}

export interface TurnHoldScheduleOptions {
  deliver: () => void;
  isStillValid?: () => boolean;
  urgent?: boolean;
}

export interface TurnEndHoldGateOptions {
  provider?: string;
  envOverride?: string;
  maxHoldMs?: number;
  now?: () => number;
  log?: (message: string) => void;
}

export function extractTurnProvider(event?: unknown, ctx?: unknown): string | undefined {
  if (event && typeof event === "object") {
    const ev = event as Record<string, unknown>;
    if (typeof ev.provider === "string" && ev.provider.trim() !== "") {
      return ev.provider.trim();
    }
    if (ev.model && typeof ev.model === "object") {
      const p = (ev.model as Record<string, unknown>).provider;
      if (typeof p === "string" && p.trim() !== "") return p.trim();
    }
  }
  if (ctx && typeof ctx === "object") {
    const c = ctx as Record<string, unknown>;
    if (typeof c.provider === "string" && c.provider.trim() !== "") {
      return c.provider.trim();
    }
    if (c.model && typeof c.model === "object") {
      const p = (c.model as Record<string, unknown>).provider;
      if (typeof p === "string" && p.trim() !== "") return p.trim();
    }
  }
  return undefined;
}

export function resolveProviderHoldMs(provider?: string, envOverride?: string): number {
  const rawEnv = typeof envOverride === "string" ? envOverride.trim() : "";
  if (rawEnv !== "") {
    const parsed = Number(rawEnv);
    if (Number.isFinite(parsed) && parsed >= 0) {
      return Math.min(MAX_CONFIGURED_HOLD_MS, Math.floor(parsed));
    }
  }
  const norm = typeof provider === "string" ? provider.trim().toLowerCase() : "";
  if (!norm) return PROVIDER_HOLD_DEFAULTS_MS.default;
  if (norm in PROVIDER_HOLD_DEFAULTS_MS) {
    return PROVIDER_HOLD_DEFAULTS_MS[norm];
  }
  if (norm.includes("anthropic") || norm.includes("claude")) return PROVIDER_HOLD_DEFAULTS_MS.claude;
  if (norm.includes("openai") || norm.includes("codex")) return PROVIDER_HOLD_DEFAULTS_MS.codex;
  if (norm.includes("google") || norm.includes("gemini")) return PROVIDER_HOLD_DEFAULTS_MS.gemini;
  return PROVIDER_HOLD_DEFAULTS_MS.default;
}

interface PendingDelivery {
  deliver: () => void;
  isStillValid: () => boolean;
  enqueuedAt: number;
}

/**
 * Provider-aware hold gate preventing premature turn-end / idle injection
 * across streaming chunk and consecutive tool-call micro-gaps while keeping
 * genuinely idle deliveries immediate.
 */
export class TurnEndHoldGate {
  private provider: string;
  private readonly envOverride: string | undefined;
  private readonly maxHoldMs: number;
  private readonly now: () => number;
  private readonly log?: (message: string) => void;

  private readonly inFlightToolIds = new Set<string>();
  private unnamedToolCount = 0;
  private turnActive = false;
  private lastActivityAt = 0;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private pending: PendingDelivery[] = [];

  private heldCount = 0;
  private flushedCount = 0;
  private droppedStaleCount = 0;
  private maxHoldFlushes = 0;

  constructor(options: TurnEndHoldGateOptions = {}) {
    this.provider = options.provider?.trim() ?? "";
    this.envOverride = options.envOverride;
    this.maxHoldMs =
      typeof options.maxHoldMs === "number" && Number.isFinite(options.maxHoldMs) && options.maxHoldMs > 0
        ? options.maxHoldMs
        : DEFAULT_MAX_HOLD_MS;
    this.now = options.now ?? (() => Date.now());
    this.log = options.log;
  }

  private get holdMs(): number {
    return resolveProviderHoldMs(this.provider, this.envOverride);
  }

  private get inFlightTools(): number {
    return this.inFlightToolIds.size + this.unnamedToolCount;
  }

  private setProvider(provider?: string): void {
    if (typeof provider === "string" && provider.trim() !== "") {
      this.provider = provider.trim();
    }
  }

  private clearTimer(): void {
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
  }

  private isSettled(nowMs: number): boolean {
    if (this.turnActive || this.inFlightTools > 0) return false;
    if (this.lastActivityAt === 0) return true;
    return nowMs - this.lastActivityAt >= this.holdMs;
  }

  private reschedule(): void {
    this.clearTimer();
    if (this.pending.length === 0) return;

    const nowMs = this.now();
    const earliestEnqueue = this.pending[0].enqueuedAt;
    const maxDeadline = earliestEnqueue + this.maxHoldMs;
    const msUntilMax = Math.max(0, maxDeadline - nowMs);

    if (this.isSettled(nowMs) || msUntilMax === 0) {
      this.flush(msUntilMax === 0 && !this.isSettled(nowMs));
      return;
    }

    let waitMs: number;
    if (!this.turnActive && this.inFlightTools === 0 && this.lastActivityAt > 0) {
      const settleAt = this.lastActivityAt + this.holdMs;
      waitMs = Math.min(msUntilMax, Math.max(1, settleAt - nowMs));
    } else {
      waitMs = Math.min(msUntilMax, Math.max(1, this.holdMs));
    }

    this.timer = setTimeout(() => {
      this.timer = null;
      const curNow = this.now();
      if (this.isSettled(curNow)) {
        this.flush(false);
        return;
      }
      if (this.pending.length > 0 && curNow - this.pending[0].enqueuedAt >= this.maxHoldMs) {
        this.flush(true);
        return;
      }
      this.reschedule();
    }, waitMs);
  }

  private flush(hitMaxHold: boolean): void {
    this.clearTimer();
    if (this.pending.length === 0) return;
    const batch = this.pending.splice(0, this.pending.length);
    if (hitMaxHold) {
      this.maxHoldFlushes += 1;
      this.log?.(`[AMG] turn-end hold ceiling (${this.maxHoldMs}ms) reached; flushing ${batch.length} held delivery(s)`);
    }
    for (const item of batch) {
      if (!item.isStillValid()) {
        this.droppedStaleCount += 1;
        continue;
      }
      this.flushedCount += 1;
      item.deliver();
    }
  }

  noteTurnStart(provider?: string): void {
    this.setProvider(provider);
    this.turnActive = true;
    this.lastActivityAt = this.now();
  }

  noteToolStart(toolCallId?: string): void {
    if (typeof toolCallId === "string" && toolCallId !== "") {
      this.inFlightToolIds.add(toolCallId);
    } else {
      this.unnamedToolCount += 1;
    }
    this.lastActivityAt = this.now();
  }

  noteToolEnd(toolCallId?: string): void {
    if (typeof toolCallId === "string" && toolCallId !== "") {
      this.inFlightToolIds.delete(toolCallId);
    } else if (this.unnamedToolCount > 0) {
      this.unnamedToolCount -= 1;
    }
    this.lastActivityAt = this.now();
    this.reschedule();
  }

  noteStreamChunk(provider?: string): void {
    this.setProvider(provider);
    this.lastActivityAt = this.now();
    if (this.pending.length > 0) {
      this.reschedule();
    }
  }

  noteTurnEnd(provider?: string): void {
    this.setProvider(provider);
    this.turnActive = false;
    this.lastActivityAt = this.now();
    this.reschedule();
  }

  schedule(options: TurnHoldScheduleOptions): boolean {
    const isValid = options.isStillValid ?? (() => true);
    if (!isValid()) {
      this.droppedStaleCount += 1;
      return false;
    }
    const nowMs = this.now();
    if (options.urgent || this.holdMs === 0 || this.isSettled(nowMs)) {
      this.flushedCount += 1;
      options.deliver();
      return true;
    }
    this.heldCount += 1;
    this.pending.push({
      deliver: options.deliver,
      isStillValid: isValid,
      enqueuedAt: nowMs,
    });
    this.log?.(
      `[AMG] held notification during turn settle window (provider=${this.provider || "default"}, hold_ms=${this.holdMs}, tools=${this.inFlightTools})`,
    );
    this.reschedule();
    return false;
  }

  cancel(reason?: string): number {
    this.clearTimer();
    this.turnActive = false;
    this.inFlightToolIds.clear();
    this.unnamedToolCount = 0;
    this.lastActivityAt = 0;
    const dropped = this.pending.length;
    if (dropped > 0) {
      this.pending = [];
      this.droppedStaleCount += dropped;
      this.log?.(`[AMG] dropped ${dropped} held delivery(s) on ${reason || "cancel"}`);
    }
    return dropped;
  }

  stats(): TurnHoldStats {
    return {
      heldCount: this.heldCount,
      flushedCount: this.flushedCount,
      droppedStaleCount: this.droppedStaleCount,
      maxHoldFlushes: this.maxHoldFlushes,
      provider: this.provider || "default",
      holdMs: this.holdMs,
      pendingCount: this.pending.length,
    };
  }
}

interface MinimalLifecycleRegistrar {
  on(event: string, handler: (event: unknown, ctx?: unknown) => unknown): void;
}

/**
 * Subscribe a Hold Gate to host turn/tool/stream hooks without duplicating
 * wiring across OMP and Pi extensions.
 */
export function bindTurnHoldLifecycle(registrar: unknown, gate: TurnEndHoldGate): void {
  const api = registrar as Partial<MinimalLifecycleRegistrar> | null | undefined;
  if (!api || typeof api.on !== "function") return;
  const on = api.on.bind(api);

  on("agent_start", (event, ctx) => gate.noteTurnStart(extractTurnProvider(event, ctx)));
  on("turn_start", (event, ctx) => gate.noteTurnStart(extractTurnProvider(event, ctx)));
  on("tool_execution_start", (event) => {
    const toolCallId =
      event && typeof event === "object" && "toolCallId" in event && typeof event.toolCallId === "string"
        ? event.toolCallId
        : undefined;
    gate.noteToolStart(toolCallId);
  });
  on("tool_execution_end", (event) => {
    const toolCallId =
      event && typeof event === "object" && "toolCallId" in event && typeof event.toolCallId === "string"
        ? event.toolCallId
        : undefined;
    gate.noteToolEnd(toolCallId);
  });
  on("message_update", (event, ctx) => gate.noteStreamChunk(extractTurnProvider(event, ctx)));
  on("turn_end", (event, ctx) => gate.noteTurnEnd(extractTurnProvider(event, ctx)));
  on("agent_end", (event, ctx) => gate.noteTurnEnd(extractTurnProvider(event, ctx)));
}
