import { describe, test } from "bun:test";
import assert from "node:assert/strict";
import {
  DEFAULT_MAX_HOLD_MS,
  PROVIDER_HOLD_DEFAULTS_MS,
  TurnEndHoldGate,
  extractTurnProvider,
  resolveProviderHoldMs,
} from "./turn_hold.js";

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("resolveProviderHoldMs & extractTurnProvider", () => {
  test("resolves known provider windows and respects AMG_TURN_HOLD_MS override", () => {
    assert.equal(resolveProviderHoldMs("anthropic"), PROVIDER_HOLD_DEFAULTS_MS.anthropic);
    assert.equal(resolveProviderHoldMs("Claude-Sonnet"), PROVIDER_HOLD_DEFAULTS_MS.claude);
    assert.equal(resolveProviderHoldMs("openai"), PROVIDER_HOLD_DEFAULTS_MS.openai);
    assert.equal(resolveProviderHoldMs("Codex"), PROVIDER_HOLD_DEFAULTS_MS.codex);
    assert.equal(resolveProviderHoldMs("google"), PROVIDER_HOLD_DEFAULTS_MS.google);
    assert.equal(resolveProviderHoldMs("gemini-2.5"), PROVIDER_HOLD_DEFAULTS_MS.gemini);
    assert.equal(resolveProviderHoldMs("unknown"), PROVIDER_HOLD_DEFAULTS_MS.default);
    assert.equal(resolveProviderHoldMs("anthropic", "0"), 0);
    assert.equal(resolveProviderHoldMs("anthropic", "42"), 42);
    assert.equal(resolveProviderHoldMs("anthropic", "99999"), 5000);
    assert.equal(DEFAULT_MAX_HOLD_MS, 2000);

    assert.equal(extractTurnProvider({ provider: "anthropic" }, {}), "anthropic");
    assert.equal(extractTurnProvider({}, { model: { provider: "openai" } }), "openai");
  });
});

describe("TurnEndHoldGate", () => {
  test("delivers immediately when genuinely idle or urgent", () => {
    const gate = new TurnEndHoldGate({ provider: "anthropic" });
    const hits: string[] = [];
    const imm = gate.schedule({ deliver: () => hits.push("idle") });
    assert.equal(imm, true);
    assert.deepEqual(hits, ["idle"]);

    gate.noteTurnStart("anthropic");
    const urg = gate.schedule({ deliver: () => hits.push("urgent"), urgent: true });
    assert.equal(urg, true);
    assert.deepEqual(hits, ["idle", "urgent"]);
  });

  test("holds across tool-call micro-gaps and flushes after settle window", async () => {
    const logs: string[] = [];
    const gate = new TurnEndHoldGate({
      provider: "claude",
      envOverride: "40",
      maxHoldMs: 500,
      log: (m) => logs.push(m),
    });

    const delivered: string[] = [];
    gate.noteTurnStart("anthropic");
    gate.noteToolStart("tc-1");
    gate.noteToolEnd("tc-1");
    gate.noteTurnEnd("anthropic");

    // Immediately after turn_end, window hasn't elapsed -> held!
    const immediate = gate.schedule({ deliver: () => delivered.push("n1") });
    assert.equal(immediate, false);
    assert.deepEqual(delivered, []);
    assert.equal(gate.stats().heldCount, 1);
    assert.ok(logs.some((m) => m.includes("held notification")));

    // Before 40ms elapses, another stream chunk arrives -> resets settle deadline
    await sleep(15);
    gate.noteStreamChunk("anthropic");
    await sleep(30);
    assert.deepEqual(delivered, [], "must stay held across trailing activity micro-gap");

    await sleep(35);
    assert.deepEqual(delivered, ["n1"]);
    assert.equal(gate.stats().flushedCount, 1);
  });

  test("flushes when maxHoldMs ceiling is hit and drops stale items on cancel", async () => {
    const gate = new TurnEndHoldGate({
      provider: "codex",
      envOverride: "200",
      maxHoldMs: 45,
    });
    const delivered: string[] = [];
    gate.noteTurnStart("codex");
    gate.noteToolStart("tc-long");

    gate.schedule({ deliver: () => delivered.push("ceil") });
    assert.deepEqual(delivered, []);

    await sleep(70);
    assert.deepEqual(delivered, ["ceil"]);
    assert.equal(gate.stats().maxHoldFlushes, 1);

    // Stale cancellation
    gate.noteTurnStart("codex");
    gate.schedule({ deliver: () => delivered.push("never") });
    const dropped = gate.cancel("session_switch");
    assert.equal(dropped, 1);
    assert.equal(gate.stats().droppedStaleCount, 1);
    await sleep(60);
    assert.deepEqual(delivered, ["ceil"]);
  });
});
