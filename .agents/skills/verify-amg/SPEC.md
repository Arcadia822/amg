# verify-amg specification

## Intent

Give a cold agent a runnable verification workflow for AMG's coordinator and worker journey across local OMP, host-c1 and box-c1, plus isolated shared web UI and public Agent tools. Keep entry points, observable behavior and evidence requirements mapped to the real product.

## Scope

Cover named Inbox App creation and discovery, creation-time token issuance, externally supplied subscription credentials, program-only senders, idle continuation in the original OMP session, busy input serialization (serial queued follow-ups in same context), manual authenticated cursor history query with pagination (missed same-session notifications never auto-injected on reconnect; owner Mail Hold FIFO buffer auto-draining onto replacement sessions), duplicate identification via dedup_key, clear badges marking seen while clear notifications is independent, explicit receiver-session resubscription through `amg_subscribe`, project-level durable Ops Groups with Markdown-masked `@Name` doorbells, and Runtime registration and interactive new-session creation. Do not add creation approval, token exchange, dedicated Inbox subscription tools, separate subscriber kinds or exclusive bindings as prerequisites. Verify token checks on subscription, history, detail and direct HTTP paths without storing secrets; human credential reveal happens on the trusted-network management surface without a global management key. Runtime is mandatory even for local execution; AMG is not a runner. Also retain progressive reading, notifications, read-only AMG Pad Overview (`/api/v1/overview` + `ManagementReadScope`), sources/plugins/Lark bot channels, host `TurnEndHoldGate`, native plugins (`claude`, `codex`, `agy`), and transport checks (`/api/v1/tool-schemas` ETag/gzip caching). Browser proof covers shared web content, while Runtime session interaction and native Mac lifecycle require evidence on their actual surfaces. The builtin Task and Timer Apps, App document storage with compare-and-set, the App credential vault, and the product's own `amg doctor`/`amg status` surfaces are in scope and each has its own feature file; platform OAuth outside `amg lark setup` device flow and any capability the current implementation does not expose stay outside scope.

## Evidence model

Use production commands and queries. Keep action transcripts, complete responses, screenshots, coordinator and Runtime session IDs, Inbox and message IDs, cursor pages, real report contents, model tool receipts and cleanup proof under `.amg/logs/verify-amg/<run>`. Record machine roles and actual addresses. Do not store credentials or model authentication content. Helpers mutate only owned disposable gateways, workspaces and sessions; clean remote Runtime sessions by recorded identity, never by process name or host-wide cleanup.

## Validation

Require valid frontmatter, resolved links, executable helper and feature maps. Run the isolated Launch, Doctor, seed, one focused feature and Cleanup as a baseline. Then execute every required journey row in SKILL.md with local OMP and both remote development hosts. Require no added human prompt, unchanged coordinator ID for idle/busy reception, actual report reads, manual retained cursor pagination with no spontaneous old-message turn, and a different receiver ID after explicit Inbox takeover. For new-session require a registered runtime in the frozen snapshot, its authoritative session and actual display/interaction evidence. Heartbeats, gateway-local child processes, an amg_open receipt alone and historical pass counts do not certify the new journey. Missing product behavior fails; inaccessible prerequisites block; unexecuted cases remain not exercised.

## Maintenance

Update feature files and helper together when API keys, selectors, commands or lifecycle change. Preserve named historical run evidence; start a new run for each check. Keep source paths in SOURCES.md. Trigger for proving AMG behavior, not for protocol design or unrelated projects. Use /maintain-verification-skill for updates.
