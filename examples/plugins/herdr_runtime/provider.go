package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type Provider struct {
	config  ProviderConfig
	journal *Journal
	client  *HerdrClient

	// activeCreates holds the request ids whose creation is currently running.
	// It is the single piece of coordination the creation lane and read-only
	// queries share: while an id is here its record is still being written, so no
	// read-only query may settle or promote it.
	mu            sync.Mutex
	activeCreates map[string]struct{}
}

func NewProvider(cfg ProviderConfig, journal *Journal) *Provider {
	return &Provider{
		config:        cfg,
		journal:       journal,
		client:        NewHerdrClient(),
		activeCreates: map[string]struct{}{},
	}
}

// beginCreate marks one request id as having a creation in flight and returns the
// release. The mark spans the whole handler, native mutation and final journal
// write included, so a read-only query can never observe half of a creation.
func (p *Provider) beginCreate(requestID string) func() {
	p.mu.Lock()
	if p.activeCreates == nil {
		p.activeCreates = map[string]struct{}{}
	}
	p.activeCreates[requestID] = struct{}{}
	p.mu.Unlock()

	return func() {
		p.mu.Lock()
		delete(p.activeCreates, requestID)
		p.mu.Unlock()
	}
}

// createInFlight reports whether the creation for requestID is still running.
func (p *Provider) createInFlight(requestID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.activeCreates[requestID]
	return ok
}

// activeCreationAnswer is the only answer a read-only query may give about a
// request whose creation is still in flight: unknown, with the reason. Nothing is
// promoted and no native lookup runs, so a half-written record and an in-flight
// native mutation can never be reported as a settled outcome. The creation's own
// reply carries that outcome.
func activeCreationAnswer(requestID string) RuntimeCreateResult {
	return RuntimeCreateResult{
		Status: RuntimeStatusUnknown,
		Error:  fmt.Sprintf("creation for request %q is still in flight; its own reply carries the outcome and no state is promoted meanwhile", requestID),
	}
}

// Runtimes returns the discoverable RuntimeSpec declarations.
func (p *Provider) Runtimes() []RuntimeSpec {
	return []RuntimeSpec{
		{
			ID:          "local",
			Name:        "Local Herdr",
			Harnesses:   []string{"omp"},
			Description: "Local Herdr runtime target",
			Enabled:     true,
		},
		{
			ID:          "host-c1",
			Name:        "host-c1 Herdr",
			Harnesses:   []string{"omp"},
			Description: "Remote Herdr runtime on host-c1",
			Enabled:     true,
		},
		{
			ID:          "box-c1",
			Name:        "box-c1 Herdr",
			Harnesses:   []string{"omp"},
			Description: "Remote Herdr runtime on box-c1",
			Enabled:     true,
		},
	}
}

// statusProbeTimeout bounds one runtime.status probe.
//
// The provider serves its RPCs one at a time, so a target that stops answering
// must not be able to occupy that loop: this probe is read-only, and a bounded
// "offline" answer is strictly more useful than a stalled heartbeat that starves
// every other Runtime. The bound sits inside the host's own probe budget, so this
// plugin always answers before its caller gives up.
//
// It is applied here only. A create_session dispatch carries post-dispatch
// uncertainty that a blanket deadline would misreport as a rejection, so that
// path keeps its caller's own deadline and its native-evidence classification.
//
// A healthy but slow remote target takes about 1.8s on the physical path this
// provider actually uses, so the bound is 2.5s rather than 2s: it still sits
// clearly inside the host's own 3s probe budget once the pipe bound is added, and
// it cannot report a reachable target as offline for being slow.
const statusProbeTimeout = 2500 * time.Millisecond

// HandleStatus handles the runtime.status RPC. Online reflects a real reachable
// native target, never the existence of a plugin process.
//
// A failed or timed-out probe answers online=false with the probe's own detail
// instead of an error, so the caller keeps its last successful heartbeat while
// the failure stays visible.
func (p *Provider) HandleStatus(ctx context.Context, params RuntimeStatusParams) (RuntimeStatusResult, error) {
	target, err := p.config.ResolveTarget(params.RuntimeID)
	if err != nil {
		return RuntimeStatusResult{
			RuntimeID: params.RuntimeID,
			Online:    false,
			State:     "unregistered",
			Detail:    err.Error(),
		}, nil
	}

	// A caller that already gave up and a target that never answers both land in
	// the probe below, and both have to release this loop promptly.
	probeCtx, cancel := context.WithTimeout(ctx, statusProbeTimeout)
	defer cancel()
	online, state, detail, _ := p.client.CheckStatus(probeCtx, target, p.config.SessionName)
	return RuntimeStatusResult{
		RuntimeID: params.RuntimeID,
		Online:    online,
		State:     state,
		Detail:    detail,
	}, nil
}

// maxInitialInputBytes is the native CLI's own limit for a file argument: above it
// the file body is skipped silently, which would produce a session that never
// received its instruction. The provider therefore refuses such a request before it
// journals an attempt or dispatches any native mutation, instead of reporting a
// delivery that could not happen.
const maxInitialInputBytes = 5 * 1024 * 1024

// HandleCreateSession handles the runtime.create_session RPC.
func (p *Provider) HandleCreateSession(ctx context.Context, req RuntimeCreateRequest) (RuntimeCreateResult, error) {
	rejected := func(msg string) (RuntimeCreateResult, error) {
		return RuntimeCreateResult{Status: RuntimeStatusRejected, Error: msg}, nil
	}

	if strings.TrimSpace(req.RequestID) == "" {
		return rejected("request_id is required")
	}

	// From here this request owns its record: read-only queries for the same
	// request id answer unknown until this handler's outcome is written.
	endCreate := p.beginCreate(req.RequestID)
	defer endCreate()

	target, err := p.config.ResolveTarget(req.Runtime)
	if err != nil {
		return rejected(err.Error())
	}

	if req.Harness != "omp" {
		return rejected(fmt.Sprintf("unsupported harness %q: the herdr provider supports 'omp'", req.Harness))
	}

	agentName := StableAgentName(req.RequestID)

	// Idempotency: one request_id maps to exactly one native session. A prior
	// outcome is reported from recorded facts plus native evidence, never by
	// blindly re-running the creation.
	if existing, ok := p.journal.GetRecord(req.RequestID); ok {
		if existing.RuntimeID != "" && existing.RuntimeID != req.Runtime {
			return rejected(fmt.Sprintf("request_id %q is already registered for runtime %q", req.RequestID, existing.RuntimeID))
		}
		switch existing.State {
		case RuntimeStatusRejected:
			return RuntimeCreateResult{Status: RuntimeStatusRejected, Error: existing.Error}, nil
		default:
			// created / attempt / unknown: only recorded facts plus native
			// evidence can settle these.
			return p.confirmedResult(ctx, existing)
		}
	}

	// The frozen snapshot's workspace must be explicit. A guessed fallback
	// directory would place a session somewhere nobody selected, so a blank
	// workspace is rejected before any native mutation is dispatched.
	workspace := strings.TrimSpace(req.Workspace)
	if workspace == "" {
		return rejected("workspace is required: the frozen new-session snapshot must name an explicit workspace")
	}

	// The instruction is composed exactly once, as the bytes that travel to the
	// native CLI as a file argument, and validated against the native file limit
	// before anything is recorded or dispatched.
	input := composeOperatorMessage(req)
	if len(input) > maxInitialInputBytes {
		msg := fmt.Sprintf("the composed initial input is %d bytes, above the native %d-byte file-argument limit; no session was created", len(input), maxInitialInputBytes)
		_ = p.journal.RecordRejection(req.RequestID, msg)
		return rejected(msg)
	}

	// Reachable gateway resolution fails closed for a remote target before any
	// mutation is dispatched.
	reachableGateway, err := p.config.ResolveGatewayURL(req.Runtime, req.GatewayURL)
	if err != nil {
		_ = p.journal.RecordRejection(req.RequestID, err.Error())
		return rejected(err.Error())
	}

	// Pre-flight: the native target must actually be reachable.
	online, state, detail, _ := p.client.CheckStatus(ctx, target, p.config.SessionName)
	if !online {
		msg := fmt.Sprintf("target %q is unavailable (state %q: %s)", req.Runtime, state, detail)
		_ = p.journal.RecordRejection(req.RequestID, msg)
		return rejected(msg)
	}

	// Load the real OMP extension as a complete bundle: the entrypoint and every
	// shared module it imports. There is no partial fallback: a missing or empty
	// dependency is an explicit failure here, before any session exists, not a
	// session that fails later inside the Harness.
	extensionBundle, err := loadExtensionContent()
	if err != nil {
		msg := fmt.Sprintf("omp extension unavailable: %v", err)
		_ = p.journal.RecordRejection(req.RequestID, msg)
		return rejected(msg)
	}

	// Write-ahead journal entry. No native mutation is dispatched until this
	// attempt is durably recorded.
	if _, attemptErr := p.journal.RecordAttempt(req, p.config.SessionName, agentName); attemptErr != nil {
		return rejected(fmt.Sprintf("the write-ahead attempt for this request is not durably recorded: %v", attemptErr))
	}

	// Everything below dispatches native mutations, so a failure is only
	// definitive when native evidence confirms nothing was created.
	resolveFailure := func(stage string, stageErr error) (RuntimeCreateResult, error) {
		return p.classifyAfterMutation(ctx, target, req, agentName, stage, stageErr)
	}

	// Owned, session-scoped extension deployment.
	extensionPath, err := p.client.DeployExtension(ctx, target, p.config.SessionName, extensionBundle)
	if err != nil {
		_ = p.journal.RecordRejection(req.RequestID, fmt.Sprintf("extension deployment failed: %v", err))
		return rejected(fmt.Sprintf("failed to deploy omp extension: %v", err))
	}

	// Owned per-run session freshness. The native CLI otherwise resumes the agent's
	// persistent history whatever the command line carries, so this run gets its own
	// overlay: it is the only configuration the provider writes, it sits beside the
	// extension it just deployed, and it is passed explicitly on the start command
	// line. No global or project configuration is read or written.
	//
	// The overlay is exactly the root document the native CLI reads for a session:
	// one key, no wrapper, newline terminated.
	overlayPath, err := p.client.DeployConfigOverlay(ctx, target, p.config.SessionName, []byte("autoResume: false\n"))
	if err != nil {
		_ = p.journal.RecordRejection(req.RequestID, fmt.Sprintf("session overlay deployment failed: %v", err))
		return rejected(fmt.Sprintf("failed to deploy the session overlay: %v", err))
	}

	// This run's initial input, as one private file in the same owned directory. The
	// native CLI reads file arguments itself and submits the content once its
	// interactive session is ready, so the instruction never has to survive a shell
	// command line.
	inputPath, err := p.client.DeployInitialInput(ctx, target, p.config.SessionName, agentName, []byte(input))
	if err != nil {
		_ = p.journal.RecordRejection(req.RequestID, fmt.Sprintf("initial input deployment failed: %v", err))
		return rejected(fmt.Sprintf("failed to deploy this run's initial input: %v", err))
	}

	envVars := map[string]string{
		"AMG_URL":        reachableGateway,
		"AMG_TRIGGER_ID": req.TriggerID,
		"AMG_RUNTIME_ID": req.Runtime,
		"AMG_HARNESS":    req.Harness,
		"AMG_WORKSPACE":  workspace,
	}

	workspaceLabel := "amg-" + req.RequestID
	paneID, err := p.client.CreateWorkspace(ctx, target, p.config.SessionName, workspace, workspaceLabel, envVars)
	if err != nil {
		return resolveFailure("workspace create", err)
	}

	// The start command carries, in order: the extension and the arguments the
	// frozen snapshot requires, then this run's overlay — which must win over any
	// global or project configuration — and last this run's initial input as a single
	// file argument. StartAgent ends Herdr's own options with `--`; the tail itself
	// carries no separator, because the native CLI then classifies that file argument
	// as an input and reads it, while a second `--` would push it through as literal
	// message text.
	tail := []string{"-e", extensionPath}
	tail = append(tail, req.Args...)
	tail = append(tail, "--config", overlayPath, "@"+inputPath)

	if err := p.client.StartAgent(ctx, target, p.config.SessionName, agentName, "omp", paneID, tail); err != nil {
		return resolveFailure("agent start", err)
	}

	// The session exists; confirm it natively before issuing a creation receipt.
	exists, verifyErr := p.client.GetAgent(ctx, target, p.config.SessionName, agentName)
	if verifyErr != nil || !exists {
		reasons := []string{"agent start reported success but the native agent was not observed"}
		if verifyErr != nil {
			reasons = append(reasons, fmt.Sprintf("native verification failed: %v", verifyErr))
		}
		msg := strings.Join(reasons, "; ")

		if recordErr := p.journal.RecordState(req.RequestID, RuntimeStatusUnknown, "", nil, msg); recordErr != nil {
			msg = fmt.Sprintf("%s; the unresolved outcome could not be recorded: %v", msg, recordErr)
		}
		return RuntimeCreateResult{Status: RuntimeStatusUnknown, Error: msg}, nil
	}

	// A native start failure is reported through native evidence above. Nothing here
	// may claim a delivery failure this provider cannot observe: the startup message
	// travels with the start command, and the receipt write preserves any diagnostic
	// an earlier record carries instead of clearing it.
	return p.persistCreated(req.RequestID, target, agentName, paneID, ""), nil
}

// requestStatusLookupTimeout bounds the read-only native lookup that settles an
// already-recorded request id.
//
// The lookup only asks whether the recorded native agent is present, and it runs
// on a provider that serves one RPC at a time, so an unreachable target must not
// be able to turn "query the original request" into a stall. The bound is the
// same as one status probe's on purpose: a lookup that stalls still leaves the
// next Runtime's probe inside the host's own status budget.
//
// It only replaces "no answer yet" with evidence that is inconclusive, and the
// classification of an inconclusive lookup stays exactly what it was: a bounded
// Unknown, never a rejection and never a retry.
const requestStatusLookupTimeout = 2500 * time.Millisecond

// HandleRequestStatus handles the runtime.request_status RPC using the original
// request id, native evidence and the journal only.
func (p *Provider) HandleRequestStatus(ctx context.Context, params RuntimeRequestStatusParams) (RuntimeCreateResult, error) {
	// A creation for this request may be running right now. While it is, its record
	// is mid-write and only the creation's own reply may settle it, so this query
	// answers unknown without reading or promoting anything.
	if p.createInFlight(params.RequestID) {
		return activeCreationAnswer(params.RequestID), nil
	}

	rec, ok := p.journal.GetRecord(params.RequestID)
	if !ok {
		return RuntimeCreateResult{
			Status: RuntimeStatusUnknown,
			Error:  fmt.Sprintf("request %q has no recorded creation attempt", params.RequestID),
		}, nil
	}

	if rec.RuntimeID != "" && params.RuntimeID != "" && params.RuntimeID != rec.RuntimeID {
		return RuntimeCreateResult{
			Status: RuntimeStatusUnknown,
			Error:  joinDiagnostic(rec.Error, fmt.Sprintf("request %q was recorded for runtime %q, not %q", params.RequestID, rec.RuntimeID, params.RuntimeID)),
		}, nil
	}

	if rec.State == RuntimeStatusRejected {
		return RuntimeCreateResult{Status: RuntimeStatusRejected, Error: rec.Error}, nil
	}

	// The record above was read while no creation was active. The read is not
	// atomic with the creation lane, so a creation that started in between may have
	// promoted it since; that snapshot is then not an answer about this request.
	if p.createInFlight(params.RequestID) {
		return activeCreationAnswer(params.RequestID), nil
	}

	// Only the native lookup is bounded; the journal reads above are local and
	// finish on their own. A caller that already gave up and a target that never
	// answers both surface here as inconclusive evidence.
	lookupCtx, cancel := context.WithTimeout(ctx, requestStatusLookupTimeout)
	defer cancel()
	return p.confirmedResult(lookupCtx, rec)
}

// confirmedResult settles an unresolved or claimed record against native evidence.
// A created claim is only re-asserted when the agent is observed; an interrupted
// attempt is upgraded to created only once the agent is observed and the native
// identity and entry are reconstructed from the recorded session name.
func (p *Provider) confirmedResult(ctx context.Context, rec *JournalRecord) (RuntimeCreateResult, error) {
	target, err := p.config.ResolveTarget(rec.RuntimeID)
	if err != nil {
		return RuntimeCreateResult{
			Status: RuntimeStatusUnknown,
			Error:  joinDiagnostic(rec.Error, fmt.Sprintf("cannot resolve recorded runtime %q: %v", rec.RuntimeID, err)),
		}, nil
	}

	sessionName := rec.SessionName
	if sessionName == "" {
		sessionName = p.config.SessionName
	}
	agentName := rec.AgentName
	if agentName == "" {
		agentName = StableAgentName(rec.RequestID)
	}

	exists, verifyErr := p.client.GetAgent(ctx, target, sessionName, agentName)

	if rec.State == RuntimeStatusCreated {
		if verifyErr != nil {
			// A recorded diagnostic describes a real, still-true fact about this
			// session. It is reported alongside whatever this lookup observed,
			// and the prompt is never retried to re-derive it.
			return RuntimeCreateResult{
				Status:     RuntimeStatusUnknown,
				SessionRef: rec.SessionRef,
				Entry:      rec.Entry,
				Error:      joinDiagnostic(rec.Error, fmt.Sprintf("created session could not be re-verified: %v", verifyErr)),
			}, nil
		}
		if !exists {
			return RuntimeCreateResult{
				Status:     RuntimeStatusUnknown,
				SessionRef: rec.SessionRef,
				Entry:      rec.Entry,
				Error:      joinDiagnostic(rec.Error, fmt.Sprintf("recorded native agent %q is no longer present in session %q", agentName, sessionName)),
			}, nil
		}
		// A recorded delivery diagnostic (for example a failed initial prompt
		// submission) describes a real, still-true fact about this session. It is
		// re-reported, never erased by re-confirming that the session exists.
		return RuntimeCreateResult{
			Status:     RuntimeStatusCreated,
			SessionRef: rec.SessionRef,
			Entry:      rec.Entry,
			Error:      rec.Error,
		}, nil
	}

	// attempt / unknown: only native evidence can settle these.
	if verifyErr != nil {
		return RuntimeCreateResult{
			Status: RuntimeStatusUnknown,
			Error:  joinDiagnostic(rec.Error, fmt.Sprintf("creation outcome unresolved and native evidence is inconclusive: %v", verifyErr)),
		}, nil
	}
	if !exists {
		return RuntimeCreateResult{
			Status: RuntimeStatusUnknown,
			Error:  joinDiagnostic(rec.Error, fmt.Sprintf("creation attempt for agent %q did not produce a native agent in session %q", agentName, sessionName)),
		}, nil
	}
	// Observed native agent: upgrade with a reconstructed, valid entry while
	// preserving any diagnostic already recorded for this request.
	return p.persistCreated(rec.RequestID, target, agentName, rec.PaneID, ""), nil
}

// joinDiagnostic keeps a previously recorded diagnostic visible next to a fresh
// observation. It never retries the prompt or the creation to re-derive one.
func joinDiagnostic(previous, reason string) string {
	previous = strings.TrimSpace(previous)
	reason = strings.TrimSpace(reason)
	switch {
	case previous == "":
		return reason
	case reason == "":
		return previous
	case strings.Contains(reason, previous):
		return reason
	default:
		return previous + "; " + reason
	}
}

// classifyAfterMutation resolves a failure that happened after a native mutation
// was dispatched. Only confirmed native absence is a definite rejection; an
// inconclusive lookup stays unknown instead of triggering a blind reattempt.
func (p *Provider) classifyAfterMutation(ctx context.Context, target TargetConfig, req RuntimeCreateRequest, agentName, stage string, stageErr error) (RuntimeCreateResult, error) {
	exists, verifyErr := p.client.GetAgent(ctx, target, p.config.SessionName, agentName)
	if verifyErr != nil {
		msg := fmt.Sprintf("%s failed (%v) and the native state is inconclusive: %v", stage, stageErr, verifyErr)
		_ = p.journal.RecordState(req.RequestID, RuntimeStatusUnknown, "", nil, msg)
		return RuntimeCreateResult{Status: RuntimeStatusUnknown, Error: msg}, nil
	}
	if exists {
		note := fmt.Sprintf("%s reported a failure (%v) but the native agent exists; the creation is recorded as created", stage, stageErr)
		return p.persistCreated(req.RequestID, target, agentName, "", note), nil
	}

	msg := fmt.Sprintf("%s failed: %v", stage, stageErr)
	_ = p.journal.RecordState(req.RequestID, RuntimeStatusRejected, "", nil, msg)
	return RuntimeCreateResult{Status: RuntimeStatusRejected, Error: msg}, nil
}

// persistCreated records the real native identity and returns the creation receipt.
//
// errNote, when non-empty, is the diagnostic recorded alongside the created
// outcome. When empty, any diagnostic already recorded for this request (for
// example a failed initial prompt submission) is carried forward instead of
// being erased by the success write.
//
// The creation facts and the diagnostic are committed by a single durable
// journal write, so no crash window can leave a bare "created" record that has
// lost a known delivery failure.
func (p *Provider) persistCreated(reqID string, target TargetConfig, agentName, paneID, errNote string) RuntimeCreateResult {
	rec, _ := p.journal.GetRecord(reqID)
	sessionName := p.config.SessionName
	if rec != nil {
		if rec.SessionName != "" {
			sessionName = rec.SessionName
		}
		if errNote == "" {
			errNote = rec.Error
		}
	}

	sessionRef := fmt.Sprintf("herdr://%s/%s/agent/%s", target.ID, sessionName, agentName)

	entry, err := json.Marshal(buildEntry(target, sessionName, agentName))
	if err != nil {
		msg := fmt.Sprintf("native session %s exists but its attach entry could not be encoded: %v", sessionRef, err)
		if errNote != "" {
			msg = fmt.Sprintf("%s; %s", errNote, msg)
		}
		if recordErr := p.journal.RecordState(reqID, RuntimeStatusUnknown, sessionRef, nil, msg); recordErr != nil {
			msg = fmt.Sprintf("%s; the unresolved outcome could not be recorded: %v", msg, recordErr)
		}
		return RuntimeCreateResult{Status: RuntimeStatusUnknown, SessionRef: sessionRef, Error: msg}
	}

	if persistErr := p.journal.RecordCreated(reqID, paneID, sessionRef, entry, errNote); persistErr != nil {
		// The native session exists, but the ownership record is not durable.
		// Reporting a settled creation here would let a restart lose the session.
		msg := fmt.Sprintf("native session %s exists but its creation record could not be persisted: %v", sessionRef, persistErr)
		if errNote != "" {
			msg = fmt.Sprintf("%s; %s", errNote, msg)
		}
		return RuntimeCreateResult{Status: RuntimeStatusUnknown, SessionRef: sessionRef, Entry: entry, Error: msg}
	}

	return RuntimeCreateResult{
		Status:     RuntimeStatusCreated,
		SessionRef: sessionRef,
		Entry:      entry,
		Error:      errNote,
	}
}

// buildEntry returns the terminal command a user runs to attach to the session.
//
// A remote attach has to travel through SSH, which joins its trailing arguments
// into one command line for the remote shell. The native invocation is therefore
// assembled as a single shell-quoted command string, so a configured Herdr path
// containing spaces or metacharacters still runs the intended executable.
func buildEntry(target TargetConfig, sessionName, agentName string) RuntimeEntry {
	if target.SSHHost == "" {
		return RuntimeEntry{
			Kind:    "command",
			Command: []string{target.HerdrPath, "--session", sessionName, "agent", "attach", agentName},
		}
	}

	remote := strings.Join([]string{
		shellQuote(target.HerdrPath),
		"--session", shellQuote(sessionName),
		"agent", "attach", shellQuote(agentName),
	}, " ")

	return RuntimeEntry{
		Kind:    "command",
		Command: []string{"ssh", "-t", "--", target.SSHHost, remote},
	}
}

// composeOperatorMessage builds the single operator message exactly once:
// event identifier, event summary and the resolved instruction. The original
// event body is never duplicated here, and no credential ever enters the text.
func composeOperatorMessage(req RuntimeCreateRequest) string {
	var b strings.Builder

	if req.Event.ID != "" {
		fmt.Fprintf(&b, "[AMG] Event ID: %s\n", req.Event.ID)
	}
	if req.Event.AppID != "" || req.Event.Type != "" {
		fmt.Fprintf(&b, "[AMG] Source: app=%s type=%s\n", req.Event.AppID, req.Event.Type)
	}
	if req.Event.Channel != "" {
		fmt.Fprintf(&b, "[AMG] Channel: %s\n", req.Event.Channel)
	}
	if req.Event.Summary.Title != "" {
		fmt.Fprintf(&b, "[AMG] Summary: %s\n", req.Event.Summary.Title)
	}
	if req.Event.Summary.Body != "" {
		fmt.Fprintf(&b, "[AMG] %s\n", req.Event.Summary.Body)
	}
	if strings.TrimSpace(req.Instruction) != "" {
		fmt.Fprintf(&b, "\n%s\n", strings.TrimSpace(req.Instruction))
	}

	return strings.TrimSpace(b.String())
}

// extensionBundleFile is one file of the deployed OMP extension bundle: the path
// it takes inside this run's session-owned directory, and its bytes.
type extensionBundleFile struct {
	Path    string
	Content []byte
}

const (
	// extensionEntrypointPath is the file the Harness loads. The paths below it are
	// the modules that entrypoint imports, at the specifiers it imports them by, so
	// each one has to land exactly there.
	extensionEntrypointPath = "omp/index.ts"
	extensionHintsPath      = "shared/hints.ts"
	extensionEndpointPath   = "shared/endpoint.ts"
	extensionSsePath        = "shared/sse.ts"
	extensionToolSpecsPath  = "shared/tool_specs.ts"
	extensionTurnHoldPath   = "shared/turn_hold.ts"
)

// ExtensionBundle is the complete set of files the shipped OMP extension needs at
// its deployed location.
//
// The entrypoint imports its shared modules by relative path — `../shared/hints.js`,
// `../shared/endpoint.js`, `../shared/tool_specs.js` and `../shared/turn_hold.js`, and
// the endpoint imports `./sse.js` — so every one of them has to sit beside it in the
// same session-owned directory. A bundle missing any of them is incomplete: it is neither
// deployed nor launched, because the Harness would fail on it exactly as it fails on a
// missing module.
type ExtensionBundle struct {
	IndexContent     []byte
	HintsContent     []byte
	EndpointContent  []byte
	SseContent       []byte
	ToolSpecsContent []byte
	TurnHoldContent  []byte
}

// files returns the bundle's files in their fixed deploy order: the shared
// dependencies first, the entrypoint last, so the entrypoint never appears beside
// a dependency that was not written.
func (b ExtensionBundle) files() []extensionBundleFile {
	return []extensionBundleFile{
		{Path: extensionHintsPath, Content: b.HintsContent},
		{Path: extensionEndpointPath, Content: b.EndpointContent},
		{Path: extensionSsePath, Content: b.SseContent},
		{Path: extensionToolSpecsPath, Content: b.ToolSpecsContent},
		{Path: extensionTurnHoldPath, Content: b.TurnHoldContent},
		{Path: extensionEntrypointPath, Content: b.IndexContent},
	}
}

// validate reports the first file of the bundle that is missing or empty, so the
// failure names the file instead of surfacing later as a Harness module
// resolution error against a deployed directory.
func (b ExtensionBundle) validate() error {
	for _, file := range b.files() {
		if len(file.Content) == 0 {
			return fmt.Errorf("OMP extension bundle is incomplete: %s has no content", file.Path)
		}
	}
	return nil
}

// readExtensionFile reads one file of the bundle and reports its absolute path
// when it cannot be read or is empty, so an operator can act on the failure before
// any session exists.
func readExtensionFile(what, file, hint string) ([]byte, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		abs, _ := filepath.Abs(file)
		return nil, fmt.Errorf("%s %s could not be read (%v); %s", what, abs, err, hint)
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("%s %s is empty; %s", what, file, hint)
	}
	return data, nil
}

// loadExtensionContent loads the real shipped OMP extension and every shared
// module it imports.
//
// There is no embedded or partial fallback: either the explicitly configured path
// together with its sibling shared directory, or the repository-relative shipped
// extension and shared directory, is used — otherwise the creation fails.
func loadExtensionContent() (ExtensionBundle, error) {
	const (
		shippedExtensionPath = "../../../extensions/omp/index.ts"
		shippedSharedDir     = "../../../extensions/shared"

		entrypointHint = "check AMG_OMP_EXTENSION_PATH"
		sharedHint     = "the OMP extension imports it by relative path, so it has to sit in the shared directory beside the extension"
	)

	var indexPath, sharedDir string
	if explicit := strings.TrimSpace(os.Getenv("AMG_OMP_EXTENSION_PATH")); explicit != "" {
		indexPath = explicit
		sharedDir = filepath.Join(filepath.Dir(explicit), "..", "shared")
	} else {
		indexPath = shippedExtensionPath
		sharedDir = shippedSharedDir
	}

	index, err := readExtensionFile("OMP extension", indexPath, entrypointHint)
	if err != nil {
		return ExtensionBundle{}, err
	}
	hints, err := readExtensionFile("OMP extension shared dependency", filepath.Join(sharedDir, "hints.ts"), sharedHint)
	if err != nil {
		return ExtensionBundle{}, err
	}
	endpoint, err := readExtensionFile("OMP extension shared dependency", filepath.Join(sharedDir, "endpoint.ts"), sharedHint)
	if err != nil {
		return ExtensionBundle{}, err
	}
	sse, err := readExtensionFile("OMP extension shared dependency", filepath.Join(sharedDir, "sse.ts"), sharedHint)
	if err != nil {
		return ExtensionBundle{}, err
	}
	toolSpecs, err := readExtensionFile("OMP extension shared dependency", filepath.Join(sharedDir, "tool_specs.ts"), sharedHint)
	if err != nil {
		return ExtensionBundle{}, err
	}
	turnHold, err := readExtensionFile("OMP extension shared dependency", filepath.Join(sharedDir, "turn_hold.ts"), sharedHint)
	if err != nil {
		return ExtensionBundle{}, err
	}

	return ExtensionBundle{
		IndexContent:     index,
		HintsContent:     hints,
		EndpointContent:  endpoint,
		SseContent:       sse,
		ToolSpecsContent: toolSpecs,
		TurnHoldContent:  turnHold,
	}, nil
}
