# App document storage

Core owns one durable document engine and gives each App a compare-and-set store through its context. Apps never see SQL, file paths or an engine handle; they read a document with its revision and commit a full replacement against an expected revision.

## Sub-features

- `namespace` is per App and per relative document name. The logical names never reach a caller as a path, and **both** components are encoded on disk: one document is `<data-dir>/appstate/docs/<enc(app)>/<enc(doc)>.json`, where `enc` is lowercase base32hex without padding of the exact UTF-8 bytes. A document named `journal.json` is therefore *not* at `.../journal.json`; encode the name too. The engine directory also holds `LOCK` and `CEILING`: `CEILING` is the durable record of how far the directory flush chain reaches, not a size or document-count limit.
- `read` returns the current revision and the stored payload. A missing document returns `RevisionAbsent` (0) with an empty payload instead of an error; a stored JSON `null` keeps its bytes because the revision says it exists.
- `commit` replaces the whole payload only when the current revision equals the expected one, and returns the new revision. There is no unconditional write, and a mismatch is the wire error `code=-32007` with `data.kind="state_conflict"` and `data.detail.expected`/`data.detail.actual` as decimal strings.
- `payload` is `json.RawMessage`: exactly one valid JSON value, outer JSON whitespace trimmed, everything inside kept as literal text, at most 1 MiB (`MaxDocBytes`). Numbers are never re-encoded, so a 64-bit integer a caller committed is the bytes a later read returns.
- `app-tool-output-fidelity` checks the public tool response independently of the stored payload. Commit `9007199254740993`, then require that exact integer in both the independent disk envelope and the HTTP/MCP tool read. The external App-tool boundary now uses `json.Decoder.UseNumber()` to preserve numeric literals. A historical run before that fix stored the correct integer but returned `9007199254740992`; retain that evidence as a pre-fix failure, not as the expected current result. Record pass or failure from the observed values. If storage is exact but a response is rounded, fail the response check and preserve both observations. Do not change the expected integer into a string or compare it through `float64`.
- `payload-null` a stored `null` is a real value at a real revision, distinct from an absent document: the read returns it as `payload: null` with a revision greater than 0.
- `envelope` on disk is `{v, rev, sum, payload}` with `v=1` and `sum = sha256(rev || 0x00 || payload)`. An unknown version, a checksum mismatch or an unparsable document fails closed: reads and writes refuse, nothing is initialized empty and no `.bak` is replayed.
- `durability` writes temp → writes content → fileSync → rename → parent dirSync, flushing the directory chain through the persisted `CEILING` determined when the engine opens. A retry cannot narrow that flush obligation. A directory sync whose outcome cannot be confirmed marks the engine stopped: later commits are refused until it is closed and reopened, so an unclear outcome is never overwritten as "not committed".
- `single-writer` takes a lifetime lock on `<data-dir>/appstate`: a second process on the same data directory is refused with `app state engine locked by another process` before it can read or write.
- `consumers` are Task (one `tasks` document holding records, pending effects and operation records, committed as a whole) and Timer (its `timers` document), plus any plugin App using the SDK's `ctx.state.read` / `ctx.state.commit`. Cleanup is not automatic: disabling or uninstalling an App keeps its documents, and reclaiming a namespace is a separate explicit operation.
- `background-scope` gives an activated App the same store through its App context, so a plugin commits from `ctx.state.read`/`ctx.state.commit` outside any tool call. The owned Python probe does not implement `ctx.activate`; the live background-scope evidence comes from the repository's Go SDK probe (`internal/plugin/testdata/sdkprobe`, driven through the SDK's own `Handler`/`AppContext`), where a document committed by the activated scope keeps its revision and payload across a disable→enable cycle.

## How to get to it (user POV)

There is no HTTP route and no UI for App documents; the only clients are the in-process Apps and a plugin's own context. An operator inspects `<data-dir>/appstate` read-only. Everything a person or an Agent does with Task or Timer is the real entry point into this engine.

## Driving it with verify.py

Preconditions: an owned run with `launch`, `doctor`, `seed`. `scripts/fixtures/appstate_probe/` is an owned plugin whose single App tool `appstate_probe` reads and commits one document with an explicit expected revision - the only way to exercise compare-and-set from outside the gateway, because no HTTP route exposes the store.

1. **Install the probe.** `$H http --run <run> --method POST --route /api/v1/plugins --json '{"path":"<repo>/.agents/skills/verify-amg/scripts/fixtures/appstate_probe"}'`. Require the install to succeed, `amg_catalog` to list App `appstateprobe`, and `/api/v1/tool-schemas` to publish the tool `appstate_probe`.
2. **Absent document first.** `$H cli --run <run> -- tool appstate_probe --session verify-receiver --json '{"doc":"probe","action":"read"}'` must answer `ok=true, revision=0, payload=null` - absent is not an error.
3. **Create with revision 0.** `$H cli --run <run> -- tool appstate_probe --session verify-receiver --json '{"doc":"probe","action":"commit","expected":0,"payload":{"n":9007199254740993}}'`. Require `ok=true, revision=1`. The probe returns no size field, so measure size consequences only through the on-disk file (step 8), never by inventing a response field.
4. **Read it back.** `$H cli --run <run> -- tool appstate_probe --session verify-receiver --json '{"doc":"probe","action":"read"}'` must return `revision=1` and the payload with the integer unchanged (no float rounding). Repeat it for a document committed with `payload:null` and require `revision` greater than 0 with `payload: null`, which is not the absent state.
5. **CAS conflict.** Replay the same commit with `"expected":0`. Require `ok=false`, `code=-32007`, `data.kind="state_conflict"`, `data.detail.expected="0"` and `data.detail.actual="1"`. A read afterwards must still show revision 1 and the original payload.
6. **Advance the revision.** Commit with `"expected":1` and a new payload; require `revision=2`.
7. **Large payload.** Commit a body of roughly 70 KiB in one JSON value and require it to be accepted and read back with the same semantic payload (compare the parsed value; a real 71691-byte body passed, so never hardcode a size). Confirm the stored byte length from the on-disk `payload` in step 8 rather than from any tool field. A payload over 1 MiB must be refused without changing the revision.
8. **Parent proof on disk.** Read the file directly (read-only):
   ```sh
   ENC=$(python3 -c 'import base64;print(base64.b32hexencode(b"appstateprobe").decode().lower().rstrip("="))')
   ENCDOC=$(python3 -c 'import base64;print(base64.b32hexencode(b"probe").decode().lower().rstrip("="))')
   DATA=$(python3 -c 'import json;print(json.load(open(".amg/logs/verify-amg/<run>/instance.json"))["data_dir"])')
   python3 - "$DATA/appstate/docs/$ENC/$ENCDOC.json" <<'PY'
   import json,sys
   env=json.load(open(sys.argv[1]))
   print({"v":env["v"],"rev":env["rev"],"payload":env["payload"]})
   PY
   ```
   Require `v=1`, `rev` equal to the revision the tool returned, and the payload bytes to match what was committed. The checksum (`sum`) binds rev to payload, so an edited revision or a flipped payload byte cannot pass a later read.
9. **Tamper fails closed** (use a separate disposable run). Stop its gateway, change the stored payload without updating its checksum, restart on the same data directory with a recorded PID and run doctor before driving. The probe must return HTTP `200` with `ok=false`, `code=-32008` and `data.kind="state_corrupt"`; reads and commits to that damaged document refuse without replacing it with an empty value. A corrupt document does not stop writes to other documents or namespaces; an unconfirmed commit is the separate engine-wide stopped state. Discard the owned run after preserving the refusal and disk evidence.
10. **Second writer.** With the owned gateway live, start another `bin/amg serve --data-dir <same data-dir>`; it must exit with `app state engine locked by another process`.
11. **Consumer documents.** Create a task and set a timer (`amg_task_create`, `amg_timer_set`), then require `docs/<enc("task")>/<enc("tasks")>.json` and `docs/<enc("timer")>/<enc("timers")>.json` to exist and their `rev` to advance with each tool call. Background-scope commits (an App writing outside a tool call, across a disable→enable cycle) are proven with the Go SDK probe `internal/plugin/testdata/sdkprobe`, not with this Python fixture, which implements no `ctx.activate`.
12. **Cleanup.** Uninstall the probe, `$H cleanup --run <run>`, and remove only the run's own files.

## Gotchas

A conflict is a normal concurrency outcome, not an error to retry blindly: read again, merge, and commit against the new revision. The engine's revision is Core's; an App must not invent its own. Reading a document is never a business outcome, and the probe's payload is opaque test data - do not read Task's `tasks` document as if it were the Task API; use `amg_task_*` and the retained events. The on-disk encoding is Core-internal and may change with the envelope version; assert on `v`, `rev`, `sum` and payload content, never on the file name grammar beyond locating the file.

The on-disk name is derived from both the App id and the document name, so a document called `journal.json` is not a file called `journal.json`: encode both components before locating anything, and never assume a caller-supplied name reaches the filesystem unchanged.

## Targeted admission tables (FAC-52)

Core now owns `targeted_event_admissions`, `event_audience`, `task_participant_grants`, `legacy_inbox_read_grants` and `core_migrations` in addition to the Task aggregate document. TaskStore v2 adds the pinned receiver route and participant grant ID; the Inbox file is version 2 with private `creator_session_id`, harness, workspace and binding state.
