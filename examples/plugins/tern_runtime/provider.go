package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

// Provider implements the Runtime side of the AMG plugin protocol for Tern.
type Provider struct {
	config  ProviderConfig
	journal *Journal
	client  *TernClient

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
		client:        NewTernClient(),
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
			ID:          RuntimeIDLocal,
			Name:        "Local Tern",
			Harnesses:   []string{"omp", "codex", "agy"},
			Description: "Local Tern runtime target",
			Enabled:     true,
		},
		{
			ID:          RuntimeIDTmuxLocal,
			Name:        "Local tmux",
			Harnesses:   []string{"omp", "codex", "agy"},
			Description: "Local tmux runtime target",
			Enabled:     true,
		},
		{
			ID:          RuntimeIDHostC1,
			Name:        "host-c1 Tern",
			Harnesses:   []string{"omp"},
			Description: "Remote Tern runtime on host-c1",
			Enabled:     true,
		},
		{
			ID:          RuntimeIDBoxC1,
			Name:        "box-c1 Tern",
			Harnesses:   boxC1Harnesses(p.config.Targets[RuntimeIDBoxC1]),
			Description: "Remote Tern runtime on box-c1",
			Enabled:     true,
		},
	}
}

func boxC1Harnesses(target TargetConfig) []string {
	if target.SSHHost == "" && target.AgyPath != "" {
		return []string{"omp", "codex", "agy"}
	}
	return []string{"omp"}
}

func (p *Provider) targetSupportsHarness(runtimeID, harness string) bool {
	for _, spec := range p.Runtimes() {
		if spec.ID == runtimeID {
			return slices.Contains(spec.Harnesses, harness)
		}
	}
	return false
}

// statusProbeTimeout bounds one read-only native probe.
//
// It bounds `runtime.status`, and it bounds the reachability pre-flight inside
// `runtime.create_session`. Both are read-only observations of a target that runs
// on a provider serving one RPC at a time, so a target that stops answering must
// not be able to occupy that loop: a bounded "offline" answer is strictly more
// useful than a stalled heartbeat that starves every other Runtime. The bound
// sits inside the host's own probe budget, so this plugin always answers before
// its caller gives up.
//
// It is deliberately NOT applied to the creation itself: a dispatched creation
// carries post-dispatch uncertainty that a blanket deadline would misreport as a
// rejection, so that path keeps its caller's own deadline and its native-evidence
// classification.
var statusProbeTimeout = 2500 * time.Millisecond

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

	probeCtx, cancel := context.WithTimeout(ctx, statusProbeTimeout)
	defer cancel()
	online, state, detail := p.client.CheckStatus(probeCtx, target)
	return RuntimeStatusResult{
		RuntimeID: params.RuntimeID,
		Online:    online,
		State:     state,
		Detail:    detail,
	}, nil
}

// maxInitialInputBytes is this provider's own bound for one composed initial
// input. The instruction travels to the Harness as a single file argument, and a
// body this large is not something this provider can claim to have delivered
// faithfully, so it is refused before any native mutation instead of reporting a
// delivery that could not happen.
const maxInitialInputBytes = 5 * 1024 * 1024

// HandleCreateSession handles the runtime.create_session RPC.
//
// The handler is one state machine with three hard boundaries:
//
//	write-ahead attempt        — recorded before any native mutation of this request
//	bootstrap deployment       — this run's own files; failing here is a REJECTION,
//	                             because no session create was dispatched
//	dispatched (the mark)      — committed immediately before the session create;
//	                             only from here may native evidence ever be
//	                             adopted into this record
//
// Everything after the mark is settled from native evidence and from nothing
// else, and a session is only ever recorded as this request's after it has been
// verified against this request's own identity and the frozen workspace.
func (p *Provider) HandleCreateSession(ctx context.Context, req RuntimeCreateRequest) (RuntimeCreateResult, error) {
	rejected := func(msg string) (RuntimeCreateResult, error) {
		return RuntimeCreateResult{Status: RuntimeStatusRejected, Error: msg}, nil
	}

	if strings.TrimSpace(req.RequestID) == "" {
		return rejected("request_id is required")
	}

	// From here this request owns its record: read-only queries for the same
	endCreate := p.beginCreate(req.RequestID)
	defer endCreate()

	target, err := p.config.ResolveTarget(req.Runtime)
	if err != nil {
		return rejected(err.Error())
	}

	if !p.targetSupportsHarness(req.Runtime, req.Harness) {
		return rejected(fmt.Sprintf("unsupported harness %q for runtime %q", req.Harness, req.Runtime))
	}

	deployKey, err := TernSessionName(req.RequestID)
	if err != nil {
		return rejected(err.Error())
	}

	// Idempotency: one request_id maps to exactly one native session/tab. A prior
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
			// A dispatched, created or unresolved record is settled from recorded
			// facts plus native evidence, and a bare attempt is never dispatched a
			// second time.
			return p.confirmedResult(ctx, existing)
		}
	}

	// Tern's own `--cwd` is the session's start directory and is passed as argv,
	// so it has to be an explicit absolute path: a relative or "~"-prefixed value
	// would be resolved by whichever shell happened to run, which is exactly the
	// implicit choice a frozen snapshot must not make.
	workspace := strings.TrimSpace(req.Workspace)
	if workspace == "" {
		return rejected("workspace is required: the frozen new-session snapshot must name an explicit workspace")
	}
	if !strings.HasPrefix(workspace, "/") {
		return rejected(fmt.Sprintf("workspace %q is not an absolute path: Tern's --cwd is passed as argv and is never expanded by a shell here", workspace))
	}

	sessionName, sharedSession, cleanedArgs, err := resolveTargetSession(req, target, deployKey)
	if err != nil {
		_ = p.journal.RecordRejection(req.RequestID, err.Error())
		return rejected(err.Error())
	}
	launchReq := req
	launchReq.Args = cleanedArgs

	// The instruction is composed exactly once, as the bytes that travel to the
	// Harness as a single file argument, and bounded before anything is recorded
	// or dispatched.
	input := composeOperatorMessage(launchReq)
	var agyArgs []string
	var agyPrompt string
	if req.Harness == "agy" {
		agyArgs, agyPrompt, _ = prepareAgyLaunch(launchReq)
		if len(agyPrompt) > maxAgyInputBytes {
			msg := fmt.Sprintf("the composed initial input is %d bytes, above this provider's %d-byte bound for agy; no session was created", len(agyPrompt), maxAgyInputBytes)
			_ = p.journal.RecordRejection(req.RequestID, msg)
			return rejected(msg)
		}
	} else if len(input) > maxInitialInputBytes {
		msg := fmt.Sprintf("the composed initial input is %d bytes, above this provider's %d-byte bound for one file argument; no session was created", len(input), maxInitialInputBytes)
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

	// This run's environment is composed and validated here, before anything is
	// dispatched, because the only safe place for it is this run's private launch
	// script: a native command line is readable from any process listing on the
	// target and from the pane listing, so a credential placed there would be
	// published.
	envPairs := launchEnvPairs(req, reachableGateway, target, sharedSession)
	if envErr := validateEnvValues(envPairs); envErr != nil {
		_ = p.journal.RecordRejection(req.RequestID, envErr.Error())
		return rejected(envErr.Error())
	}

	// Pre-flight: the native target must actually be reachable. This observation
	// is read-only, so it is bounded like one status probe; the creation that may
	// follow it is not, because a slow but real launch must never be misreported
	// as a rejection.
	preflightCtx, cancelPreflight := context.WithTimeout(ctx, statusProbeTimeout)
	online, state, detail := p.client.CheckStatus(preflightCtx, target)
	cancelPreflight()
	if !online {
		msg := fmt.Sprintf("target %q is unavailable (state %q: %s)", req.Runtime, state, detail)
		_ = p.journal.RecordRejection(req.RequestID, msg)
		return rejected(msg)
	}

	// Collision guard for exclusive per-request sessions: Tern assigns names
	// freely, so a session that already carries this request's name is not this
	// request's. Shared sessions (e.g. <ABBR>-Tasks) intentionally reuse an
	// existing session by adding a new tab.
	if !sharedSession {
		collisionCtx, cancelCollision := context.WithTimeout(ctx, statusProbeTimeout)
		existing, collisionErr := p.client.FindSession(collisionCtx, target, sessionName)
		cancelCollision()
		if collisionErr != nil {
			msg := fmt.Sprintf("the target's session listing could not be read to check whether %q is already taken: %v; refusing to dispatch", sessionName, collisionErr)
			_ = p.journal.RecordRejection(req.RequestID, msg)
			return rejected(msg)
		}
		if existing.Found {
			msg := fmt.Sprintf("a native session named %q already exists (native id %d) and is not this request's; refusing to dispatch", sessionName, existing.ID)
			_ = p.journal.RecordRejection(req.RequestID, msg)
			return rejected(msg)
		}
	}

	// Write-ahead journal entry. No native mutation is dispatched until this
	// attempt is durably recorded.
	if _, attemptErr := p.journal.RecordAttemptWithSession(req, sessionName, deployKey, sharedSession); attemptErr != nil {
		return rejected(fmt.Sprintf("the write-ahead attempt for this request is not durably recorded: %v", attemptErr))
	}

	// Bootstrapping this run's own files under deployKey. These are native
	// mutations, but none of them is the session: a failure here is therefore a
	// rejection.
	var extensionPath, overlayPath, inputPath, launchScriptPath string
	hooksDir := ""
	switch req.Harness {
	case "codex":
		// The Codex TUI refuses a redirected stdin ("stdin is not a terminal"), so
		// this run's instruction travels through the pane's own composer after the
		// session is live; a payload the pane could not carry is refused here,
		// before any native mutation, rather than reported as delivered.
		if len(input) > maxCodexInputBytes {
			msg := fmt.Sprintf("the composed initial input is %d bytes, above the %d-byte bound for typing it into the Codex pane; no session was created", len(input), maxCodexInputBytes)
			_ = p.journal.RecordRejection(req.RequestID, msg)
			return rejected(msg)
		}
		material, materialErr := loadCodexMaterial(req, reachableGateway)
		if materialErr != nil {
			msg := fmt.Sprintf("codex material unavailable: %v", materialErr)
			_ = p.journal.RecordRejection(req.RequestID, msg)
			return rejected(msg)
		}
		hooksDir, err = p.client.DeployCodexMaterial(ctx, target, deployKey, material)
		if err != nil {
			return p.rejectBeforeDispatch(req.RequestID, "codex material deployment", err)
		}
		launchScriptPath, err = p.client.DeployLaunchScript(ctx, target, deployKey,
			codexLaunchScript(envPairs, target.CodexPath, cleanedArgs, hooksDir, workspace))
		if err != nil {
			return p.rejectBeforeDispatch(req.RequestID, "launch script deployment", err)
		}
	case "agy":
		if strings.TrimSpace(agyPrompt) != "" {
			inputPath, err = p.client.DeployInitialInput(ctx, target, deployKey, []byte(agyPrompt))
			if err != nil {
				return p.rejectBeforeDispatch(req.RequestID, "initial input deployment", err)
			}
		}
		agyBin := strings.TrimSpace(target.AgyPath)
		if agyBin == "" {
			agyBin = "agy"
		}
		cleanupDeployDir := ""
		if sharedSession {
			cleanupDeployDir, err = p.client.DeployDir(ctx, target, deployKey)
			if err != nil {
				return p.rejectBeforeDispatch(req.RequestID, "deploy directory resolution", err)
			}
		}
		launchScriptPath, err = p.client.DeployLaunchScript(ctx, target, deployKey,
			agyLaunchScript(envPairs, agyBin, agyArgs, inputPath, cleanupDeployDir))
		if err != nil {
			return p.rejectBeforeDispatch(req.RequestID, "launch script deployment", err)
		}
	default:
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

		extensionPath, err = p.client.DeployExtension(ctx, target, deployKey, extensionBundle)
		if err != nil {
			return p.rejectBeforeDispatch(req.RequestID, "extension deployment", err)
		}

		overlayPath, err = p.client.DeployConfigOverlay(ctx, target, deployKey, []byte("autoResume: false\n"))
		if err != nil {
			return p.rejectBeforeDispatch(req.RequestID, "session overlay deployment", err)
		}

		inputPath, err = p.client.DeployInitialInput(ctx, target, deployKey, []byte(input))
		if err != nil {
			return p.rejectBeforeDispatch(req.RequestID, "initial input deployment", err)
		}

		launchScriptPath, err = p.client.DeployLaunchScript(ctx, target, deployKey,
			launchScript(envPairs, target.OMPPath, cleanedArgs, extensionPath, overlayPath, inputPath))
		if err != nil {
			return p.rejectBeforeDispatch(req.RequestID, "launch script deployment", err)
		}
	}

	// Point of no return. The dispatch is recorded durably before it happens, so a
	// session can never exist that no record admits to having started; and nothing
	// recorded before this mark may ever be settled by native evidence.
	if markErr := p.journal.RecordState(req.RequestID, journalStateDispatched, "", nil, ""); markErr != nil {
		msg := fmt.Sprintf("the dispatch of this request's session could not be recorded durably (%v); no session was created", markErr)
		_ = p.journal.RecordRejection(req.RequestID, msg)
		return rejected(msg)
	}

	// Tern's LAUNCH argument is one argv of its own, so it names the interpreter
	// and the script, and nothing else.
	launch := sessionLaunch{
		SessionName:   sessionName,
		Workspace:     workspace,
		Command:       []string{"/bin/sh", launchScriptPath},
		SharedSession: sharedSession,
	}
	if sharedSession {
		launch.TabTitle = deriveTabTitle(req)
	}

	created, err := p.client.CreateSession(ctx, target, launch)
	if err != nil {
		return p.classifyAfterDispatch(ctx, target, req.RequestID, sessionName, deployKey, workspace, "session create", err)
	}
	// Record the native identity immediately upon receiving the creation reply
	// before any observation. If persisting fails, the create outcome stays unknown
	// and request_status will still settle on these exact ids once confirmed.
	if recordErr := p.journal.RecordDispatchedIdentity(req.RequestID, created.ID, created.BlockID); recordErr != nil {
		return p.unresolvedAfterDispatch(req.RequestID,
			fmt.Sprintf("session create reported native ids (session %d, block %d) but they could not be recorded in the journal: %v", created.ID, created.BlockID, recordErr))
	}

	// The session exists; confirm it natively before issuing a creation receipt.
	// The creation reply's ids are the identity this request now owns, and they
	// must match exactly.
	verified, verifyErr := p.observeAndVerify(ctx, target, sessionName, sessionIdentity{
		SessionID: created.ID,
		BlockID:   created.BlockID,
		DeployKey: deployKey,
	}, workspace)
	if verifyErr != nil {
		return p.unresolvedAfterDispatch(req.RequestID,
			fmt.Sprintf("session create reported success but the native session could not be confirmed: %v", verifyErr))
	}
	// The session is live at the exact identity this request dispatched. A Codex
	// session still has to receive its instruction: the TUI cannot read it from a
	// redirected stdin, so it is typed into the pane this provider just created,
	// after the pane's own composer is observable as ready. A delivery failure is
	// recorded beside the created outcome -- the session exists, so it is never
	// reported as a rejection and never settled from a guess about what the model
	// saw.
	deliveryNote := ""
	if req.Harness == "codex" {
		if deliveryErr := p.deliverCodexInitialInput(ctx, target, sessionName, verified.BlockID, input); deliveryErr != nil {
			deliveryNote = fmt.Sprintf("the session is live but its initial input was not confirmed as delivered: %v", deliveryErr)
		}
	}
	return p.persistCreated(req.RequestID, target, verified, deliveryNote), nil
}

// sessionIdentity is the native identity a request already knows about its
// session. A zero field means "not known yet"; it never means "any".
type sessionIdentity struct {
	SessionID int64
	BlockID   int64
	// DeployKey identifies this request's private launch directory
	// (~/.amg/extensions/tern_runtime/<DeployKey>/launch.sh). When empty,
	// sessionName is used for legacy exclusive sessions.
	DeployKey string
	// RequireLaunchMaterial demands that the session's own command line name this
	// run's private launch material. It is how a request whose session create was
	// dispatched before any id could be recorded is still settled on real launch
	// evidence instead of on a name.
	RequireLaunchMaterial bool
}

// observeAndVerify reads the target's listing and verifies the named session
// against the identity this request already knows and the frozen workspace.
func (p *Provider) observeAndVerify(ctx context.Context, target TargetConfig, sessionName string, expected sessionIdentity, workspace string) (nativeSession, error) {
	observed, err := p.client.FindSession(ctx, target, sessionName)
	if err != nil {
		return nativeSession{}, err
	}
	return p.verifyObservedSession(ctx, target, sessionName, expected, observed, workspace)
}

// verifyObservedSession is the single ownership check of this provider: the
// creation path and every recovery path run it, so a session that merely shares a
// name is never accepted as this request's.
//
// A native id this request already knows — from its creation reply or from its own
// record — must match exactly: a session created later under the same name is a
// different session and is never substituted for this one.
//
// A recorded block is looked up among the session's own blocks rather than assumed
// to be the first one, so a tab or block that merely moved is still found and still
// verified; when the recorded block is gone, the session is not re-bound to
// whatever block happens to be first now.
//
// When the request knows no block yet — its dispatch happened but nothing was
// recorded — the session may only be claimed on real launch evidence: the block's
// own command line must name this run's private launch material. A name alone
// never settles it.
//
// The block must then be a live pane running in the frozen workspace, compared
// against the path the TARGET itself resolves.
func (p *Provider) verifyObservedSession(ctx context.Context, target TargetConfig, sessionName string, expected sessionIdentity, observed nativeSession, workspace string) (nativeSession, error) {
	if !observed.Found {
		return nativeSession{}, fmt.Errorf("no session named %q was in the target's session listing", sessionName)
	}
	if expected.SessionID != 0 && observed.ID != expected.SessionID {
		return nativeSession{}, fmt.Errorf("session %q carries native id %d, not the id %d this request already recorded; a session that merely shares the name is not this request's", sessionName, observed.ID, expected.SessionID)
	}

	sigKey := expected.DeployKey
	if sigKey == "" {
		sigKey = sessionName
	}

	blockID := expected.BlockID
	switch {
	case blockID == 0:
		if expected.RequireLaunchMaterial {
			signature := LaunchMaterialSignature(sigKey)
			blockID = observed.findBlockBySignature(signature)
			if blockID == 0 {
				if len(observed.Blocks) == 0 {
					return nativeSession{}, fmt.Errorf("session %q has no block to interact with", sessionName)
				}
				return nativeSession{}, fmt.Errorf("session %q has no block showing this request's own launch material (%q), so the session is not this request's", sessionName, signature)
			}
		} else {
			blockID = observed.firstBlockID()
		}
	case !observed.hasBlock(blockID):
		return nativeSession{}, fmt.Errorf("session %q does not list block %d, the block this request already recorded; a different block is not substituted for it", sessionName, blockID)
	}
	if blockID == 0 {
		return nativeSession{}, fmt.Errorf("session %q has no block to interact with", sessionName)
	}

	if expected.RequireLaunchMaterial {
		signature := LaunchMaterialSignature(sigKey)
		if !strings.Contains(observed.evidenceFor(blockID), signature) {
			return nativeSession{}, fmt.Errorf("block %d of session %q does not show this request's own launch material (%q), so the session is not this request's", blockID, sessionName, signature)
		}
	}

	present, cwd, running, err := p.client.paneFacts(ctx, target, blockID)
	if err != nil {
		return nativeSession{}, err
	}
	if !present {
		return nativeSession{}, fmt.Errorf("block %d is not in the target's pane tree", blockID)
	}
	if !running {
		return nativeSession{}, fmt.Errorf("block %d has already exited", blockID)
	}
	if workspace != "" && cwd != "" && cwd != workspace {
		// A workspace can be a symlink (macOS /tmp is one), and Tern reports the
		// path its own session resolved. The pane is therefore judged against the
		// path the TARGET resolves, never against one guessed here.
		physical, physErr := p.client.canonicalWorkspace(ctx, target, workspace)
		if physErr != nil {
			return nativeSession{}, fmt.Errorf("block %d runs in %q, not in the frozen workspace %q, and that path could not be resolved on the target to compare: %v", blockID, cwd, workspace, physErr)
		}
		if physical != cwd {
			return nativeSession{}, fmt.Errorf("block %d runs in %q, not in the frozen workspace %q (the target resolves it to %q)", blockID, cwd, workspace, physical)
		}
	}

	observed.BlockID = blockID
	return observed, nil
}

// requestStatusLookupTimeout bounds the read-only native lookup that settles an
// already-recorded request id.
//
// The lookup only asks whether the recorded native session is present, and it
// runs on a provider that serves one RPC at a time, so an unreachable target must
// not be able to turn "query the original request" into a stall.
var requestStatusLookupTimeout = 2500 * time.Millisecond

// HandleRequestStatus handles the runtime.request_status RPC using the original
// request id, native evidence and the journal only. It never dispatches anything.
func (p *Provider) HandleRequestStatus(ctx context.Context, params RuntimeRequestStatusParams) (RuntimeCreateResult, error) {
	// A creation for this request may be running right now. While it is, its
	// record is mid-write and only the creation's own reply may settle it, so this
	// query answers unknown without reading or promoting anything.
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
	// atomic with the creation lane, so a creation that started in between may
	// have promoted it since; that snapshot is then not an answer about this
	// request.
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

// confirmedResult settles an already-recorded request against native evidence.
//
// Only a record that shows a dispatched session create may be settled: a
// write-ahead attempt is not evidence that any session was created, so a session
// that happens to carry this request's name is never adopted into it. A record
// that does show a dispatch is settled only by a session that passes the same
// ownership check the creation itself passed, and a session that cannot be
// observed leaves the outcome unknown — never a rejection.
func (p *Provider) confirmedResult(ctx context.Context, rec *JournalRecord) (RuntimeCreateResult, error) {
	target, err := p.config.ResolveTarget(rec.RuntimeID)
	if err != nil {
		return pendingResult(rec, fmt.Sprintf("cannot resolve recorded runtime %q: %v", rec.RuntimeID, err)), nil
	}

	sessionName := rec.SessionName
	if sessionName == "" {
		derived, deriveErr := TernSessionName(rec.RequestID)
		if deriveErr != nil {
			return pendingResult(rec, fmt.Sprintf("recorded request id cannot form a native session name: %v", deriveErr)), nil
		}
		sessionName = derived
	}

	switch rec.State {
	case RuntimeStatusCreated, journalStateDispatched:
		// A dispatched or created record may be settled by native evidence.
	default:
		return pendingResult(rec, fmt.Sprintf("request %q has no record of a dispatched session create (state %q); a native listing alone cannot settle it, and no session is adopted from it", rec.RequestID, rec.State)), nil
	}

	// A block that was never recorded can only be chosen from what the target
	// lists, so the session is claimed on this run's own launch material as well.
	deployKey := recordDeployKey(rec)
	if deployKey == "" {
		deployKey = sessionName
	}
	identity := sessionIdentity{
		SessionID:             rec.NativeSessionID,
		BlockID:               rec.NativeBlockID,
		DeployKey:             deployKey,
		RequireLaunchMaterial: rec.NativeBlockID == 0,
	}
	verified, verifyErr := p.observeAndVerify(ctx, target, sessionName, identity, rec.Workspace)
	if verifyErr != nil {
		return pendingResult(rec, fmt.Sprintf("the session this request dispatched could not be confirmed: %v", verifyErr)), nil
	}

	// Observed and verified: settle it as created, keeping every fact the record
	// already carries — including its native ids, which are never rewritten.
	return p.persistCreated(rec.RequestID, target, verified, ""), nil
}

// pendingResult reports an unsettled record as unknown, keeping every fact the
// record already carries: a session ref, an entry and a previously recorded
// diagnostic are historical, so a query never erases or rewrites them.
func pendingResult(rec *JournalRecord, reason string) RuntimeCreateResult {
	return RuntimeCreateResult{
		Status:     RuntimeStatusUnknown,
		SessionRef: rec.SessionRef,
		Entry:      rec.Entry,
		Error:      joinDiagnostic(rec.Error, reason),
	}
}

// joinDiagnostic keeps a previously recorded diagnostic visible next to a fresh
// observation. It never retries the creation to re-derive one.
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

// rejectBeforeDispatch reports a failure that happened before any session create
// was dispatched for this request.
//
// Such a failure is definite: this request owns no native session, so nothing is
// claimed, no identity is invented, and a session that already carries this
// request's name is somebody else's. Only failures of this kind become rejections.
func (p *Provider) rejectBeforeDispatch(reqID, stage string, stageErr error) (RuntimeCreateResult, error) {
	msg := fmt.Sprintf("%s failed: %v; no session create was dispatched for this request", stage, stageErr)
	if rec, ok := p.journal.GetRecord(reqID); ok && rec != nil {
		msg = joinDiagnostic(rec.Error, msg)
	}
	if recordErr := p.journal.RecordRejection(reqID, msg); recordErr != nil {
		msg = fmt.Sprintf("%s; the rejection could not be recorded: %v", msg, recordErr)
	}
	return RuntimeCreateResult{Status: RuntimeStatusRejected, Error: msg}, nil
}

// classifyAfterDispatch resolves a failure that happened after this request's
// session create was dispatched — and only such a failure is ever routed here.
//
// A session that is observed is verified against this request's own identity and
// the frozen workspace before it is recorded as created, so a same-named session
// is never adopted; a session that cannot be observed, or that fails that check,
// leaves the outcome unknown and the record still marked as dispatched.
func (p *Provider) classifyAfterDispatch(ctx context.Context, target TargetConfig, reqID, sessionName, deployKey, workspace, stage string, stageErr error) (RuntimeCreateResult, error) {
	// No id was recorded — the create failed before it could be observed — so the
	// session is claimed on this run's own launch material, the workspace and a
	// live pane, never on the name alone.
	verified, verifyErr := p.observeAndVerify(ctx, target, sessionName, sessionIdentity{
		DeployKey:             deployKey,
		RequireLaunchMaterial: true,
	}, workspace)
	if verifyErr != nil {
		return p.unresolvedAfterDispatch(reqID,
			fmt.Sprintf("%s failed (%v) and the session this request dispatched could not be confirmed: %v", stage, stageErr, verifyErr))
	}

	note := fmt.Sprintf("%s reported a failure (%v) but the session it dispatched is live in the frozen workspace; the creation is recorded as created", stage, stageErr)
	return p.persistCreated(reqID, target, verified, note), nil
}

// unresolvedAfterDispatch records that this request's session create was
// dispatched while its outcome stays unresolved.
//
// The dispatch mark is kept, because it is the fact that says a session may
// exist; only state "unknown" would throw that fact away and forbid every later
// query from settling a session that is really there.
func (p *Provider) unresolvedAfterDispatch(reqID, msg string) (RuntimeCreateResult, error) {
	sessionRef := ""
	entry := json.RawMessage(nil)
	if rec, ok := p.journal.GetRecord(reqID); ok && rec != nil {
		msg = joinDiagnostic(rec.Error, msg)
		sessionRef = rec.SessionRef
		entry = rec.Entry
	}
	if recordErr := p.journal.RecordState(reqID, journalStateDispatched, sessionRef, entry, msg); recordErr != nil {
		msg = fmt.Sprintf("%s; the unresolved outcome could not be recorded: %v", msg, recordErr)
	}
	return RuntimeCreateResult{Status: RuntimeStatusUnknown, SessionRef: sessionRef, Entry: entry, Error: msg}, nil
}

// persistCreated records the real native identity and returns the creation
// receipt.
//
// A native id this request already recorded is a historical fact and is never
// rewritten by a later observation. errNote, when non-empty, is the diagnostic
// recorded alongside the created outcome; when empty, any diagnostic already
// recorded for this request is carried forward instead of being erased by the
// success write.
//
// The creation facts and the diagnostic are committed by a single durable
// journal write, so no crash window can leave a bare "created" record that has
// lost a known delivery failure.
func (p *Provider) persistCreated(reqID string, target TargetConfig, observed nativeSession, errNote string) RuntimeCreateResult {
	rec, _ := p.journal.GetRecord(reqID)

	sessionName := ""
	sessionID, blockID := observed.ID, observed.BlockID
	if rec != nil {
		sessionName = rec.SessionName
		if errNote == "" {
			errNote = rec.Error
		}
		if rec.NativeSessionID != 0 {
			sessionID = rec.NativeSessionID
		}
		if rec.NativeBlockID != 0 {
			blockID = rec.NativeBlockID
		}
	}
	if sessionName == "" {
		derived, err := TernSessionName(reqID)
		if err != nil {
			msg := fmt.Sprintf("native session was observed but its name cannot be derived for this request: %v", err)
			_ = p.journal.RecordState(reqID, journalStateDispatched, "", nil, msg)
			return RuntimeCreateResult{Status: RuntimeStatusUnknown, Error: msg}
		}
		sessionName = derived
	}
	if sessionID == 0 || blockID == 0 {
		msg := fmt.Sprintf("native session %q was observed without a usable native session or block id; the outcome stays unresolved", sessionName)
		_ = p.journal.RecordState(reqID, journalStateDispatched, "", nil, msg)
		return RuntimeCreateResult{Status: RuntimeStatusUnknown, Error: msg}
	}

	sessionRef := fmt.Sprintf("tern://%s/session/%s/block/%d", target.ID, sessionName, blockID)
	if target.isTmux() {
		sessionRef = fmt.Sprintf("tmux:%s:%s:%s", target.ID, sessionName, formatTmuxPaneID(blockID))
	}

	entry, err := json.Marshal(buildEntryForTarget(p.config, target, sessionName))
	if err != nil {
		msg := fmt.Sprintf("native session %s exists but its interaction entry could not be encoded: %v", sessionRef, err)
		if errNote != "" {
			msg = fmt.Sprintf("%s; %s", errNote, msg)
		}
		if recordErr := p.journal.RecordState(reqID, journalStateDispatched, sessionRef, nil, msg); recordErr != nil {
			msg = fmt.Sprintf("%s; the unresolved outcome could not be recorded: %v", msg, recordErr)
		}
		return RuntimeCreateResult{Status: RuntimeStatusUnknown, SessionRef: sessionRef, Error: msg}
	}

	if persistErr := p.journal.RecordCreated(reqID, sessionID, blockID, sessionRef, entry, errNote); persistErr != nil {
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

// buildEntry returns the command a user runs to open the session they are being
// told about.
//
// It is always a command for THIS machine, run against this machine's Tern, and
// it names the session rather than a pane: `tern ctl session switch` follows the
// session to whichever host holds it, so the same entry works for a local and a
// remote session, and it keeps working when the local window is currently showing
// some other host. `tern focus <block>` is not used here because it resolves
// against the local daemon only, which is why it cannot open a remote session.
//
// The gateway never executes an entry: a command entry is a description of what
// a user opens.
func buildEntry(localTernPath, sessionName string) RuntimeEntry {
	return RuntimeEntry{
		Kind:    "command",
		Command: []string{localTernPath, "ctl", "session", "switch", sessionName},
	}
}

func buildEntryForTarget(cfg ProviderConfig, target TargetConfig, sessionName string) RuntimeEntry {
	if target.isTmux() {
		if target.SSHHost != "" {
			remoteTmux := strings.TrimSpace(target.TmuxPath)
			if remoteTmux == "" {
				remoteTmux = "tmux"
			}
			return RuntimeEntry{
				Kind:    "command",
				Command: []string{"ssh", "-t", target.SSHHost, remoteTmux, "attach-session", "-t", sessionName},
			}
		}
		tmuxBin := strings.TrimSpace(cfg.LocalTmuxPath)
		if tmuxBin == "" {
			tmuxBin = strings.TrimSpace(target.TmuxPath)
		}
		if tmuxBin == "" {
			tmuxBin = "tmux"
		}
		return RuntimeEntry{
			Kind:    "command",
			Command: []string{tmuxBin, "attach-session", "-t", sessionName},
		}
	}
	return buildEntry(cfg.LocalTernPath, sessionName)
}

// launchEnvPairs composes the environment the launched Harness must run with.
//
// The AMG contract comes first and is composed here; the target's own extra
// environment (an operator-configured host-local egress proxy, for example) is
// appended after it, so it can never silently replace a contract variable — a
// collision is refused when that configuration is loaded.
//
// These pairs travel in this run's private launch script only. They are never
// arguments of any native command.
func launchEnvPairs(req RuntimeCreateRequest, gatewayURL string, target TargetConfig, sharedSession bool) [][2]string {
	pairs := [][2]string{
		{"AMG_URL", gatewayURL},
		{"AMG_TRIGGER_ID", req.TriggerID},
		{"AMG_RUNTIME_ID", req.Runtime},
		{"AMG_HARNESS", req.Harness},
		{"AMG_WORKSPACE", req.Workspace},
		{"OMP_SKIP_SETUP", "1"},
	}
	if sharedSession && req.Harness == "agy" {
		pairs = append(pairs, [2]string{"AMG_AUTO_CLOSE_ON_COMPLETE", "1"})
	}
	return append(pairs, target.ExtraEnv...)
}

// validateEnvValues refuses a value that could not travel as one line of this
// run's launch script. Keys are validated where they are parsed, and the
// diagnostic names the variable only: an extra environment commonly carries a
// credential.
func validateEnvValues(pairs [][2]string) error {
	for _, pair := range pairs {
		if strings.ContainsAny(pair[1], "\n\r\x00") {
			return fmt.Errorf("the value of %s cannot travel in this run's launch script: it must be a single line", pair[0])
		}
	}
	return nil
}

// launchScript builds this run's private launch script.
//
// The script is the only place this run's environment exists. Every key is
// validated and every value is a single-quoted shell word, so a value holding a
// quote, a space or a metacharacter is carried as data and can never end the
// export or the exec.
//
// The Harness is exec'd, so it replaces the shell instead of running under it,
// and its file argument is last with no separator of its own: the Harness reads
// file arguments itself, and a `--` in that tail would push the argument through
// as literal message text instead of reading it.
func launchScript(envPairs [][2]string, ompPath string, args []string, extensionPath, overlayPath, inputPath string) []byte {
	var b strings.Builder
	b.WriteString("#!/bin/sh\n")
	b.WriteString("# AMG runtime launch for one request. This run's environment travels inside\n")
	b.WriteString("# this file, which is private (0600) and deployed over stdin, never in a\n")
	b.WriteString("# native command line: a command line is readable from a process listing\n")
	b.WriteString("# and from the pane listing.\n")
	for _, pair := range envPairs {
		fmt.Fprintf(&b, "export %s=%s\n", pair[0], shellQuote(pair[1]))
	}

	tail := make([]string, 0, len(args)+6)
	tail = append(tail, ompPath, "-e", extensionPath)
	tail = append(tail, args...)
	tail = append(tail, "--config", overlayPath, "@"+inputPath)

	b.WriteString("exec")
	for _, element := range tail {
		b.WriteString(" ")
		b.WriteString(shellQuote(element))
	}
	b.WriteString("\n")
	return []byte(b.String())
}

// codexLaunchScript builds the launch script for the Codex harness.
//
// Codex runs as this script's own child, never as its replacement: the script
// is the provider's own material around a process the provider owns, and when
// that process exits the script reports the end to the gateway. Codex 0.163.0
// detaches the thread on a TUI quit and its embedded app-server teardown can
// abort before the thread's SessionEnd hook runs, so the process this provider
// launched and waited for -- not a hook Codex may never invoke -- is the end
// authority here. The report is bounded and reported at most once per run; a
// hard kill of the pane's whole process group is the one path with no report,
// which leaves the session active rather than inventing an end.
//
// The SessionStart hook and the MCP bridge reach Codex as command-scope
// configuration overrides on this invocation only. Nothing is written to the
// operator's ~/.codex configuration and nothing to a project .codex directory:
// hook trust stays whatever the operator had, the update check never blocks the
// composer, and a new session starts without resuming older history.
//
// No stdin is redirected here. The Codex TUI refuses a non-terminal stdin
// outright, so this run's instruction is typed into the pane's composer by
// deliverCodexInitialInput after the session is verified, and travels in this
// run's private material only -- never as an argument of a native command.
func codexLaunchScript(envPairs [][2]string, codexPath string, args []string, hooksDir, workspace string) []byte {
	var b strings.Builder
	b.WriteString("#!/bin/sh\n")
	b.WriteString("# AMG runtime launch for one request. This run's environment travels inside\n")
	b.WriteString("# this file, which is private (0600) and deployed over stdin, never in a\n")
	b.WriteString("# native command line: a command line is readable from a process listing\n")
	b.WriteString("# and from the pane listing.\n")
	for _, pair := range envPairs {
		fmt.Fprintf(&b, "export %s=%s\n", pair[0], shellQuote(pair[1]))
	}

	tail := make([]string, 0, len(args)+10)
	tail = append(tail, codexPath, "--dangerously-bypass-hook-trust", "-C", workspace)
	tail = append(tail, codexConfigOverrides(hooksDir)...)
	tail = append(tail, args...)

	quoted := make([]string, 0, len(tail))
	for _, element := range tail {
		quoted = append(quoted, shellQuote(element))
	}
	b.WriteString(strings.Join(quoted, " "))
	b.WriteString("\n")
	// The wait status is observed here, at the moment this provider's own child
	// exits; the reporter is told it so the reported end carries its source.
	b.WriteString("amg_codex_status=$?\n")
	b.WriteString("/bin/bash " + shellQuote(hooksDir+"/session_end.sh") + " \"$amg_codex_status\"\n")
	b.WriteString("exit \"$amg_codex_status\"\n")
	return []byte(b.String())
}

// codexConfigOverrides is the command-scope Codex configuration for one run: the
// SessionStart hook and the AMG MCP bridge, all pointing at this run's own
// private material.
//
// SessionEnd is deliberately absent. Codex runs that hook when it tears a
// thread down, and a TUI quit detaches the thread instead: the pane's process
// then exits without ever dispatching it, so registering it would only describe
// an end that never arrives. The launch script reports the end from that
// process's own exit (see codexLaunchScript).
//
// The bridge is named by path only. It answers Codex's initialize/tools/list
// immediately, because Codex snapshots the tool catalog at turn start, and it
// binds each tool call from the authoritative session id Codex itself puts in
// the call metadata. `check_for_update_on_startup=false` keeps an update dialog
// from taking the keystrokes this provider types into the composer.
func codexConfigOverrides(hooksDir string) []string {
	start := "/bin/bash " + shellQuote(hooksDir+"/session_start.sh")
	bridge := hooksDir + "/amg_mcp_bridge.py"
	hooks := fmt.Sprintf(
		"hooks={SessionStart=[{hooks=[{type=\"command\",command=%s,timeout=30}]}]}",
		tomlQuote(start),
	)
	mcp := fmt.Sprintf(
		"mcp_servers.amg={command=\"python3\",args=[%s],startup_timeout_sec=120,startup_readiness=\"catalog\"}",
		tomlQuote(bridge),
	)
	return []string{
		"-c", "check_for_update_on_startup=false",
		"-c", hooks,
		"-c", mcp,
	}
}

// tomlQuote renders one value as a TOML basic string, so a path or command
// holding a quote, a backslash or a control character still parses as exactly
// that value.
func tomlQuote(value string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range value {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

const (
	maxAgyInputBytes = 128 * 1024
	agySwarmFlag     = "--amg-swarm"
	agyTeamworkFlag  = "--amg-teamwork"
)

// prepareAgyLaunch strips AMG-specific flags (such as --amg-swarm and --amg-teamwork)
// from req.Args and composes the initial agy prompt. In swarm/teamwork mode, the
// slash command is strictly placed at byte 0 so agy dispatches the native workflow
// before reading the AMG metadata.
func prepareAgyLaunch(req RuntimeCreateRequest) (agyArgs []string, prompt string, slashMode bool) {
	slashPrefix := ""
	for _, arg := range req.Args {
		switch arg {
		case agySwarmFlag:
			slashPrefix = "/swarm"
		case agyTeamworkFlag:
			slashPrefix = "/teamwork"
		default:
			agyArgs = append(agyArgs, arg)
		}
	}

	inst := strings.TrimSpace(req.Instruction)
	for _, candidate := range []string{"/swarm", "/teamwork"} {
		if inst == candidate {
			slashPrefix = candidate
			inst = ""
			break
		}
		if strings.HasPrefix(inst, candidate) {
			rest := inst[len(candidate):]
			if r, _ := utf8.DecodeRuneInString(rest); unicode.IsSpace(r) {
				slashPrefix = candidate
				inst = strings.TrimSpace(rest)
				break
			}
		}
	}

	meta := composeEventMetadata(req)
	if slashPrefix == "" {
		return agyArgs, composeOperatorMessage(req), false
	}

	switch {
	case inst != "" && meta != "":
		prompt = slashPrefix + " " + inst + "\n\n" + meta
	case inst != "":
		prompt = slashPrefix + " " + inst
	case meta != "":
		prompt = slashPrefix + " " + meta
	default:
		prompt = slashPrefix
	}
	return agyArgs, prompt, true
}

// deriveTabTitle builds a clean single-line tab title (<= 36 runes) for a
// shared Tern session tab from req.Event.Summary.Title, falling back to
// req.RequestID.
func deriveTabTitle(req RuntimeCreateRequest) string {
	raw := strings.TrimSpace(req.Event.Summary.Title)
	if raw == "" {
		raw = strings.TrimSpace(req.RequestID)
	}
	cleaned := strings.Join(strings.Fields(strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ", "\t", " ").Replace(raw)), " ")
	runes := []rune(cleaned)
	if len(runes) > 36 {
		return string(runes[:36])
	}
	return cleaned
}

// agyLaunchScript builds the private launch script for an Antigravity CLI session.
// Outer ANTIGRAVITY_* LS variables are explicitly cleared so a parent agy session's
// language server and conversation id never leak into the new session.
//
// When cleanupDeployDir is non-empty (shared Tern session runs), agy runs as a
// child process so exit status 0 prunes this request's private deploy directory
// and lets Tern auto-close the tab cleanly while leaving the shared session alive.
func agyLaunchScript(envPairs [][2]string, agyPath string, agyArgs []string, inputPath string, cleanupDeployDir string) []byte {
	var b strings.Builder
	b.WriteString("#!/bin/sh\n")
	b.WriteString("# AMG runtime launch for one agy request.\n")
	for _, pair := range envPairs {
		fmt.Fprintf(&b, "export %s=%s\n", pair[0], shellQuote(pair[1]))
	}
	b.WriteString("unset ANTIGRAVITY_CONVERSATION_ID ANTIGRAVITY_LS_ADDRESS ANTIGRAVITY_CSRF_TOKEN ANTIGRAVITY_AGENTAPI_EXE\n")
	if inputPath != "" {
		fmt.Fprintf(&b, "amg_agy_prompt=$(cat %s)\n", shellQuote(inputPath))
	}

	tail := make([]string, 0, len(agyArgs)+3)
	tail = append(tail, agyPath)
	tail = append(tail, agyArgs...)
	if cleanupDeployDir == "" {
		b.WriteString("exec")
		for _, element := range tail {
			b.WriteString(" ")
			b.WriteString(shellQuote(element))
		}
		if inputPath != "" {
			b.WriteString(" -i \"$amg_agy_prompt\"")
		}
		b.WriteString("\n")
		return []byte(b.String())
	}

	quoted := make([]string, 0, len(tail))
	for _, element := range tail {
		quoted = append(quoted, shellQuote(element))
	}
	b.WriteString(strings.Join(quoted, " "))
	if inputPath != "" {
		b.WriteString(" -i \"$amg_agy_prompt\"")
	}
	b.WriteString("\namg_agy_status=$?\n")
	fmt.Fprintf(&b, "if [ \"$amg_agy_status\" -eq 0 ]; then\n  rm -rf %s\nfi\n", shellQuote(cleanupDeployDir))
	b.WriteString("exit \"$amg_agy_status\"\n")
	return []byte(b.String())
}

// composeEventMetadata builds the [AMG] metadata lines without the instruction.
func composeEventMetadata(req RuntimeCreateRequest) string {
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
	return strings.TrimSpace(b.String())
}

// composeOperatorMessage builds the single operator message exactly once:
// event identifier, event summary and the resolved instruction. The original
// event body is never duplicated here, and no credential ever enters the text.
func composeOperatorMessage(req RuntimeCreateRequest) string {
	var b strings.Builder
	if meta := composeEventMetadata(req); meta != "" {
		b.WriteString(meta)
		b.WriteByte('\n')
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

// maxCodexInputBytes bounds one composed instruction for the Codex harness.
//
// The instruction is delivered by typing it into the pane, so it travels through
// the Tern CLI's own single argument rather than as a private file. The bound is
// what one such argument can carry on a stock target, and it is far above any
// event summary plus instruction this gateway composes; a larger payload is
// refused before any native mutation instead of being reported as delivered.
const maxCodexInputBytes = 128 * 1024

// The Codex TUI has no machine-readable readiness signal, so readiness is read
// off the pane it drew: the empty composer, or its own shortcut hint. A blocking
// dialog is named instead of typed into.
const (
	codexComposerPlaceholder = "Ask Codex to do anything"
	codexComposerHint        = "for shortcuts"
	codexComposerPollDelay   = 250 * time.Millisecond
)

// These bounds are variables so a test can shorten them; production keeps the
// generous values a real Codex boot needs.
var (
	codexComposerTimeout  = 90 * time.Second
	codexInputEchoTimeout = 20 * time.Second
)

// codexBlockingDialogMarkers name screens that would swallow whatever is typed
// next, so this provider refuses to type into them rather than guessing.
var codexBlockingDialogMarkers = []string{
	"Update available",
	"enter continue",
	"esc skip",
}

// loadCodexMaterial renders this run's private Codex material from the shipped
// scripts: the SessionStart hook, the end report the launch script runs after
// the Codex process exits, and the MCP bridge, with this run's gateway address
// and frozen launch facts baked in.
//
// There is no embedded fallback. The shipped files under extensions/codex are the
// single source, and an operator-chosen directory replaces them only explicitly.
func loadCodexMaterial(req RuntimeCreateRequest, gatewayURL string) (map[string][]byte, error) {
	dir := strings.TrimSpace(os.Getenv("AMG_CODEX_MATERIAL_PATH"))
	if dir == "" {
		dir = "../../../extensions/codex"
	}

	read := func(name string) ([]byte, error) {
		path := filepath.Join(dir, name)
		content, err := os.ReadFile(path)
		if err != nil {
			absolute, _ := filepath.Abs(path)
			return nil, fmt.Errorf("codex material %s could not be read (%v); set AMG_CODEX_MATERIAL_PATH", absolute, err)
		}
		if len(content) == 0 {
			return nil, fmt.Errorf("codex material %s is empty", path)
		}
		return content, nil
	}

	start, err := read("session_start.sh")
	if err != nil {
		return nil, err
	}
	end, err := read("session_end.sh")
	if err != nil {
		return nil, err
	}
	bridge, err := read("amg_mcp_bridge.py")
	if err != nil {
		return nil, err
	}

	renderShell := func(template string) []byte {
		rendered := strings.NewReplacer(
			"@AMG_URL@", shellQuote(gatewayURL),
			"@AMG_TRIGGER_ID@", shellQuote(req.TriggerID),
			"@AMG_RUNTIME_ID@", shellQuote(req.Runtime),
			"@AMG_WORKSPACE@", shellQuote(req.Workspace),
		).Replace(template)
		return []byte(rendered)
	}

	renderedBridge := strings.ReplaceAll(string(bridge), `"@AMG_URL@"`, strconv.Quote(gatewayURL))

	return map[string][]byte{
		"session_start.sh":  renderShell(string(start)),
		"session_end.sh":    renderShell(string(end)),
		"amg_mcp_bridge.py": []byte(renderedBridge),
	}, nil
}

// deliverCodexInitialInput delivers this run's instruction to a live Codex pane.
//
// Order matters and is all observable: the composer is awaited, the text is
// pasted, the paste is confirmed to be in the composer, and only then is it
// submitted. A pane showing a dialog is refused rather than typed into, and a
// paste that never becomes visible is reported instead of being submitted blank.
func (p *Provider) deliverCodexInitialInput(ctx context.Context, target TargetConfig, sessionName string, blockID int64, input string) error {
	if strings.TrimSpace(input) == "" {
		return nil
	}
	if err := p.awaitCodexComposer(ctx, target, sessionName, blockID); err != nil {
		return err
	}
	if err := p.client.SendPaneText(ctx, target, sessionName, blockID, input); err != nil {
		return fmt.Errorf("typing the instruction into the pane failed: %w", err)
	}
	if err := p.awaitCodexInputEcho(ctx, target, sessionName, blockID, input); err != nil {
		return err
	}
	if err := p.client.SendPaneEnter(ctx, target, sessionName, blockID); err != nil {
		return fmt.Errorf("submitting the instruction in the pane failed: %w", err)
	}
	return nil
}

// awaitCodexComposer waits for the pane to show Codex's own composer.
func (p *Provider) awaitCodexComposer(ctx context.Context, target TargetConfig, sessionName string, blockID int64) error {
	deadline := time.Now().Add(codexComposerTimeout)
	for {
		capture, err := p.client.CapturePane(ctx, target, sessionName, blockID)
		if err != nil {
			return fmt.Errorf("reading the pane before typing into it failed: %w", err)
		}
		for _, marker := range codexBlockingDialogMarkers {
			if strings.Contains(capture, marker) {
				return fmt.Errorf("the pane shows a blocking dialog (%q) instead of the Codex composer; nothing was typed", marker)
			}
		}
		if strings.Contains(capture, codexComposerPlaceholder) || strings.Contains(capture, codexComposerHint) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the Codex composer did not appear within %s", codexComposerTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(codexComposerPollDelay):
		}
	}
}

// awaitCodexInputEcho waits until the pasted instruction is visible in the pane,
// so a paste that never reached the composer is never submitted as an empty turn.
func (p *Provider) awaitCodexInputEcho(ctx context.Context, target TargetConfig, sessionName string, blockID int64, input string) error {
	probe := codexInputProbe(input)
	if probe == "" {
		return nil
	}
	deadline := time.Now().Add(codexInputEchoTimeout)
	for {
		capture, err := p.client.CapturePane(ctx, target, sessionName, blockID)
		if err != nil {
			return fmt.Errorf("reading the pane after typing into it failed: %w", err)
		}
		// A paste above Codex's own collapse threshold is rendered as its paste
		// placeholder ("[Pasted Content N chars]") instead of the literal body. That
		// placeholder is the composer's own statement that a payload of exactly this
		// length is staged, so it confirms this one paste as precisely as the visible
		// fragment does; an empty composer never shows it.
		if strings.Contains(foldWhitespace(capture), foldWhitespace(probe)) ||
			strings.Contains(capture, codexPastePlaceholder(input)) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the typed instruction was not visible in the pane within %s", codexInputEchoTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(codexComposerPollDelay):
		}
	}
}

// codexInputProbe is the shortest distinguishing fragment of the instruction
// that a wrapped composer still shows: the first non-empty line, bounded to a
// length that cannot be split across a line break of its own.
func codexInputProbe(input string) string {
	for _, line := range strings.Split(input, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		runes := []rune(trimmed)
		if len(runes) > 24 {
			runes = runes[:24]
		}
		return string(runes)
	}
	return ""
}

// codexPastePlaceholder is the composer text Codex shows in place of a collapsed
// paste. The count is the payload's character length, and Codex renders no
// placeholder at all for a paste it keeps literal, so a match only ever confirms
// this exact input.
func codexPastePlaceholder(input string) string {
	return fmt.Sprintf("[Pasted Content %d chars]", utf8.RuneCountInString(input))
}

// foldWhitespace collapses every run of whitespace to one space, so a composer
// that re-wrapped a line still compares equal to the text that was typed.
func foldWhitespace(value string) string {
	return strings.Join(strings.Fields(value), " ")
}
