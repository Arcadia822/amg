package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestResolveTargetSessionPriorityAndFactoryAutoDetect(t *testing.T) {
	home := t.TempDir()
	ws := filepath.Join(home, "factory-io-mono")
	factoryDir := filepath.Join(ws, ".factory")
	if err := os.MkdirAll(factoryDir, 0o755); err != nil {
		t.Fatalf("mkdir .factory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(factoryDir, "factory.yaml"), []byte("version: 2\nname: factory-io-mono\n"), 0o644); err != nil {
		t.Fatalf("write factory.yaml: %v", err)
	}

	target := TargetConfig{ID: RuntimeIDLocal, Backend: BackendTern}
	req := agyTestRequest(RuntimeIDLocal, home, "Do work", "--amg-tern-session=CUSTOM-Tasks", "--model", "pro")
	req.Workspace = ws
	deployKey, _ := TernSessionName(req.RequestID)

	// 1. Explicit --amg-tern-session=<NAME> wins over env and factory.yaml, and is stripped from args.
	t.Setenv("AMG_TERN_SESSION_LOCAL", "ENV-Local")
	t.Setenv("AMG_TERN_SESSION", "ENV-Global")
	name, shared, cleaned, err := resolveTargetSession(req, target, deployKey)
	if err != nil || !shared || name != "CUSTOM-Tasks" {
		t.Fatalf("priority 1 failed: name=%q shared=%v err=%v", name, shared, err)
	}
	if !slices.Equal(cleaned, []string{"--model", "pro"}) {
		t.Fatalf("expected --amg-tern-session stripped, got %v", cleaned)
	}

	// 1b. Two-token form "--amg-tern-session <NAME>" also works and is stripped.
	reqTwoTok := req
	reqTwoTok.Args = []string{"--amg-tern-session", "TWO-Tok", "--model", "flash"}
	name, shared, cleaned, err = resolveTargetSession(reqTwoTok, target, deployKey)
	if err != nil || !shared || name != "TWO-Tok" || !slices.Equal(cleaned, []string{"--model", "flash"}) {
		t.Fatalf("two-token flag failed: name=%q shared=%v cleaned=%v err=%v", name, shared, cleaned, err)
	}

	// 2a. Target-specific env AMG_TERN_SESSION_LOCAL wins over AMG_TERN_SESSION and factory.yaml.
	reqNoFlag := req
	reqNoFlag.Args = []string{"--model", "pro"}
	name, shared, _, err = resolveTargetSession(reqNoFlag, target, deployKey)
	if err != nil || !shared || name != "ENV-Local" {
		t.Fatalf("priority 2a failed: name=%q shared=%v err=%v", name, shared, err)
	}

	// 2b. Global AMG_TERN_SESSION wins over factory.yaml when target-specific env is empty.
	t.Setenv("AMG_TERN_SESSION_LOCAL", "")
	name, shared, _, err = resolveTargetSession(reqNoFlag, target, deployKey)
	if err != nil || !shared || name != "ENV-Global" {
		t.Fatalf("priority 2b failed: name=%q shared=%v err=%v", name, shared, err)
	}

	// 3a. Workspace .factory/factory.yaml name: factory-io-mono -> FAC-Tasks.
	t.Setenv("AMG_TERN_SESSION", "")
	name, shared, _, err = resolveTargetSession(reqNoFlag, target, deployKey)
	if err != nil || !shared || name != "FAC-Tasks" {
		t.Fatalf("priority 3a (factory.yaml name) failed: name=%q shared=%v err=%v", name, shared, err)
	}

	// 3b. Exact parity with factory-io-skillset layout.ts deriveProjectAbbr (^[A-Z][A-Z0-9]{2,3}$).
	for _, tc := range []struct {
		yaml string
		want string
	}{
		{"version: 2\nname: amg\n", "AMG-Tasks"},
		{"version: 2\nname: taco-service\n", "TACO-Tasks"},
		{"version: 2\nname: skillset\n", "SKI-Tasks"},
		{"version: 2\nname: io-foo\n", "IOF-Tasks"},
		{"version: 2\nname: go-x-bar\n", "GOX-Tasks"},
		{"version: 2\nname: 123-foo\n", "FOO-Tasks"},
		{"version: 2\nshort_name: \"CBI\"\nname: factory-io-mono\n", "CBI-Tasks"},
		// 2-char short_name fails ^[A-Z][A-Z0-9]{2,3}$ so falls back to name -> FAC-Tasks.
		{"version: 2\nshort_name: \"BI\"\nname: factory-io-mono\n", "FAC-Tasks"},
	} {
		if err := os.WriteFile(filepath.Join(factoryDir, "factory.yaml"), []byte(tc.yaml), 0o644); err != nil {
			t.Fatalf("write factory.yaml: %v", err)
		}
		name, shared, _, err = resolveTargetSession(reqNoFlag, target, deployKey)
		if err != nil || !shared || name != tc.want {
			t.Fatalf("factory.yaml %q failed: name=%q shared=%v err=%v want=%q", tc.yaml, name, shared, err, tc.want)
		}
	}

	// 4. Fallback when none apply: legacy exclusive per-request session.
	reqPlain := reqNoFlag
	reqPlain.Workspace = filepath.Join(home, "plain-repo")
	name, shared, _, err = resolveTargetSession(reqPlain, target, deployKey)
	if err != nil || shared || name != deployKey {
		t.Fatalf("priority 4 fallback failed: name=%q shared=%v err=%v", name, shared, err)
	}

	// 5. Target env key for box-c1 maps to AMG_TERN_SESSION_BOX_C1.
	if got := targetSessionEnvKey(RuntimeIDBoxC1); got != "AMG_TERN_SESSION_BOX_C1" {
		t.Fatalf("targetSessionEnvKey(box-c1) = %q", got)
	}
}

func TestSharedTernSessionReuseNewTabRenameAndAutoCloseLaunchScript(t *testing.T) {
	widenProbeTimeouts(t, 15*time.Second)
	home := t.TempDir()
	t.Setenv("HOME", home)
	logPath := enableInvocationLog(t)

	ws := filepath.Join(home, "factory-io-mono")
	if err := os.MkdirAll(filepath.Join(ws, ".factory"), 0o755); err != nil {
		t.Fatalf("mkdir .factory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ws, ".factory", "factory.yaml"), []byte("version: 2\nname: factory-io-mono\n"), 0o644); err != nil {
		t.Fatalf("write factory.yaml: %v", err)
	}

	req1 := agyTestRequest(RuntimeIDLocal, home, "Build BYOK", "--amg-swarm", "--model", "pro")
	req1.RequestID = "rtreq_shared_1"
	req1.Workspace = ws
	req1.Event.Summary.Title = "FAC-591 租户 BYOK 接入"

	req2 := agyTestRequest(RuntimeIDLocal, home, "Build BI", "--model", "pro")
	req2.RequestID = "rtreq_shared_2"
	req2.Workspace = ws
	req2.Event.Summary.Title = "FAC-573 BI 外壳实现"

	dk1, _ := TernSessionName(req1.RequestID)
	dk2, _ := TernSessionName(req2.RequestID)

	stateFile := filepath.Join(t.TempDir(), "state")
	// Fake tern script:
	// - Before any create: ls returns empty sessions.
	// - On `new session FAC-Tasks`: records state=1, returns session=100, tab=101, block=102.
	// - On `new tab FAC-Tasks`: records state=2, returns session=100, tab=201, block=202.
	// - `ls --json` reflects the created blocks with each request's own deployKey launch.sh!
	listing1 := listingJSONWithBlocks("FAC-Tasks", 100,
		fakeBlock{ID: 102, CWD: ws, Command: "/bin/sh " + filepath.Join(home, LaunchMaterialSignature(dk1))},
	)
	listing2 := listingJSONWithBlocks("FAC-Tasks", 100,
		fakeBlock{ID: 102, CWD: ws, Command: "/bin/sh " + filepath.Join(home, LaunchMaterialSignature(dk1))},
		fakeBlock{ID: 202, CWD: ws, Command: "/bin/sh " + filepath.Join(home, LaunchMaterialSignature(dk2))},
	)
	tree := treeJSONWithPanes(
		fakePane{ID: 102, CWD: ws},
		fakePane{ID: 202, CWD: ws},
	)

	fakeTern := writeScript(t, t.TempDir(), "fake-tern-shared", fmt.Sprintf(`#!/bin/sh
if [ -n "$FAKE_TERN_LOG" ]; then
	printf '%%s\036' "$@" >> "$FAKE_TERN_LOG"
	printf '\n' >> "$FAKE_TERN_LOG"
fi
state=$(cat %s 2>/dev/null || echo 0)
case "$1" in
--version)
	echo "tern 9.9.9 (fake)"
	;;
ls)
	if [ "$state" = "1" ]; then
		cat <<'EOF'
%s
EOF
	elif [ "$state" = "2" ]; then
		cat <<'EOF'
%s
EOF
	else
		echo '{"sessions":[],"detached":[]}'
	fi
	;;
inspect)
	cat <<'EOF'
%s
EOF
	;;
new)
	if [ "$2" = "session" ]; then
		echo 1 > %s
		echo '{"session":100,"tab":101,"block":102}'
	elif [ "$2" = "tab" ]; then
		echo 2 > %s
		echo '{"session":100,"tab":201,"block":202}'
	else
		exit 2
	fi
	;;
rename)
	echo '{"ok":true}'
	;;
*)
	echo "unexpected: $*" >&2
	exit 2
	;;
esac
`, shellQuote(stateFile), listing1, listing2, tree, shellQuote(stateFile), shellQuote(stateFile)))

	provider, journal, journalPath := newTestProvider(t, withLocalTern(fakeTern, nil), withLocalAgy("/fake/bin/agy"))

	// Launch task 1 -> creates FAC-Tasks session (no --keep-open) and renames tab.
	res1, err := provider.HandleCreateSession(context.Background(), req1)
	if err != nil || res1.Status != RuntimeStatusCreated {
		t.Fatalf("task 1 failed: res=%+v err=%v", res1, err)
	}
	if res1.SessionRef != "tern://tern-local/session/FAC-Tasks/block/102" {
		t.Fatalf("unexpected task 1 SessionRef: %q", res1.SessionRef)
	}

	// Launch task 2 -> reuses FAC-Tasks via `tern new tab` (no --keep-open) and renames tab.
	res2, err := provider.HandleCreateSession(context.Background(), req2)
	if err != nil || res2.Status != RuntimeStatusCreated {
		t.Fatalf("task 2 failed: res=%+v err=%v", res2, err)
	}
	if res2.SessionRef != "tern://tern-local/session/FAC-Tasks/block/202" {
		t.Fatalf("unexpected task 2 SessionRef: %q", res2.SessionRef)
	}

	// Verify exact Tern CLI invocations: no --keep-open on shared session, new session then new tab, plus renames.
	var sawNewSession, sawNewTab, sawRename1, sawRename2 bool
	for _, inv := range readInvocations(t, logPath) {
		if len(inv) >= 3 && inv[0] == "new" && inv[1] == "session" && inv[2] == "FAC-Tasks" {
			sawNewSession = true
			if slices.Contains(inv, "--keep-open") {
				t.Fatalf("shared session creation must NOT pass --keep-open: %v", inv)
			}
		}
		if len(inv) >= 3 && inv[0] == "new" && inv[1] == "tab" && inv[2] == "FAC-Tasks" {
			sawNewTab = true
			if slices.Contains(inv, "--keep-open") {
				t.Fatalf("shared session tab must NOT pass --keep-open: %v", inv)
			}
		}
		if len(inv) >= 3 && inv[0] == "rename" && inv[1] == "FAC-Tasks/102" && inv[2] == "FAC-591 租户 BYOK 接入" {
			sawRename1 = true
		}
		if len(inv) >= 3 && inv[0] == "rename" && inv[1] == "FAC-Tasks/202" && inv[2] == "FAC-573 BI 外壳实现" {
			sawRename2 = true
		}
	}
	if !sawNewSession || !sawNewTab || !sawRename1 || !sawRename2 {
		t.Fatalf("missing expected tern invocations: newSession=%v newTab=%v rename1=%v rename2=%v",
			sawNewSession, sawNewTab, sawRename1, sawRename2)
	}

	// Verify launch.sh for shared agy run exports AMG_AUTO_CLOSE_ON_COMPLETE=1 and prunes deployDir on exit 0.
	launchBytes, err := os.ReadFile(filepath.Join(home, RemoteDirectory, dk1, "launch.sh"))
	if err != nil {
		t.Fatalf("read launch.sh: %v", err)
	}
	launchText := string(launchBytes)
	if !strings.Contains(launchText, "export AMG_AUTO_CLOSE_ON_COMPLETE=1") {
		t.Errorf("shared agy launch.sh must export AMG_AUTO_CLOSE_ON_COMPLETE=1:\n%s", launchText)
	}
	if strings.Contains(launchText, "\nexec ") {
		t.Errorf("shared agy launch.sh must not exec so cleanup can run on exit 0:\n%s", launchText)
	}
	deployDir1 := filepath.Join(home, RemoteDirectory, dk1)
	if !strings.Contains(launchText, "rm -rf "+shellQuote(deployDir1)) {
		t.Errorf("shared agy launch.sh must prune %q on exit 0:\n%s", deployDir1, launchText)
	}

	// Verify journal survives reload with two shared-session records sharing FAC-Tasks.
	reloaded, err := NewJournal(journalPath)
	if err != nil {
		t.Fatalf("reload shared-session journal failed: %v", err)
	}
	r1, ok1 := reloaded.GetRecord(req1.RequestID)
	r2, ok2 := reloaded.GetRecord(req2.RequestID)
	if !ok1 || !ok2 || !r1.SharedSession || !r2.SharedSession || r1.DeployKey != dk1 || r2.DeployKey != dk2 {
		t.Fatalf("unexpected reloaded shared records: r1=%+v r2=%+v", r1, r2)
	}

	// Verify recovery matches block by LaunchMaterialSignature(deployKey) instead of firstBlockID()!
	// Simulate req2 dispatched without recorded NativeBlockID.
	req3 := agyTestRequest(RuntimeIDLocal, home, "Recover block 2")
	req3.RequestID = "rtreq_shared_recover"
	req3.Workspace = ws
	dk3 := dk2 // reuse dk2 signature in observed listing2 (block 202, second block, NOT firstBlockID 102!)
	if _, err := journal.RecordAttemptWithSession(req3, "FAC-Tasks", "amg-unique-rec", true); err != nil {
		t.Fatalf("record attempt: %v", err)
	}
	verified, err := provider.observeAndVerify(context.Background(), provider.config.Targets[RuntimeIDLocal], "FAC-Tasks", sessionIdentity{
		DeployKey:             dk3,
		RequireLaunchMaterial: true,
	}, ws)
	if err != nil {
		t.Fatalf("verifyObservedSession failed to locate block 202 by deployKey signature: %v", err)
	}
	if verified.BlockID != 202 {
		t.Fatalf("expected verifyObservedSession to locate block 202 (not first block 102), got %d", verified.BlockID)
	}
}

func TestSharedTernSessionRetriesNewTabOnConcurrentCreateRace(t *testing.T) {
	widenProbeTimeouts(t, 15*time.Second)
	home := t.TempDir()
	t.Setenv("HOME", home)
	logPath := enableInvocationLog(t)

	ws := filepath.Join(home, "ws")
	req := agyTestRequest(RuntimeIDLocal, home, "Race task", "--amg-tern-session=RACE-Tasks")
	req.RequestID = "rtreq_race_1"
	req.Workspace = ws
	dk, _ := TernSessionName(req.RequestID)

	createdMarker := filepath.Join(t.TempDir(), "race-created")
	listing := listingJSONWithBlocks("RACE-Tasks", 300,
		fakeBlock{ID: 302, CWD: ws, Command: "/bin/sh " + filepath.Join(home, LaunchMaterialSignature(dk))},
	)
	tree := treeJSON(302, ws)

	// Simulate race: initial `ls` says session does not exist; `new session` fails with "already exists";
	// provider automatically retries `new tab`, which succeeds!
	fakeTern := writeScript(t, t.TempDir(), "fake-tern-race", fmt.Sprintf(`#!/bin/sh
if [ -n "$FAKE_TERN_LOG" ]; then
	printf '%%s\036' "$@" >> "$FAKE_TERN_LOG"
	printf '\n' >> "$FAKE_TERN_LOG"
fi
case "$1" in
--version)
	echo "tern 9.9.9 (fake)"
	;;
ls)
	if [ -f %s ]; then
		cat <<'EOF'
%s
EOF
	else
		echo '{"sessions":[],"detached":[]}'
	fi
	;;
inspect)
	cat <<'EOF'
%s
EOF
	;;
new)
	if [ "$2" = "session" ]; then
		echo "session RACE-Tasks already exists" >&2
		exit 1
	elif [ "$2" = "tab" ]; then
		: > %s
		echo '{"session":300,"tab":301,"block":302}'
	fi
	;;
rename)
	echo '{"ok":true}'
	;;
*)
	exit 2
	;;
esac
`, shellQuote(createdMarker), listing, tree, shellQuote(createdMarker)))

	provider, _, _ := newTestProvider(t, withLocalTern(fakeTern, nil), withLocalAgy("/fake/bin/agy"))
	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil || res.Status != RuntimeStatusCreated {
		t.Fatalf("expected race retry to succeed, got res=%+v err=%v", res, err)
	}
	var sawSessionAttempt, sawTabRetry bool
	for _, inv := range readInvocations(t, logPath) {
		if len(inv) >= 2 && inv[0] == "new" && inv[1] == "session" {
			sawSessionAttempt = true
		}
		if len(inv) >= 2 && inv[0] == "new" && inv[1] == "tab" {
			sawTabRetry = true
		}
	}
	if !sawSessionAttempt || !sawTabRetry {
		t.Fatalf("expected new session followed by new tab retry, got session=%v tab=%v", sawSessionAttempt, sawTabRetry)
	}
}

func TestSharedTernSessionRetriesNewSessionOnReverseRace(t *testing.T) {
	widenProbeTimeouts(t, 15*time.Second)
	home := t.TempDir()
	t.Setenv("HOME", home)
	logPath := enableInvocationLog(t)

	ws := filepath.Join(home, "ws")
	req := agyTestRequest(RuntimeIDLocal, home, "Reverse race task", "--amg-tern-session=REV-Tasks")
	req.RequestID = "rtreq_rev_race_1"
	req.Workspace = ws
	dk, _ := TernSessionName(req.RequestID)

	recreatedMarker := filepath.Join(t.TempDir(), "rev-recreated")
	staleListing := listingJSONWithBlocks("REV-Tasks", 400, fakeBlock{ID: 401, CWD: ws, Command: "/bin/sh /old"})
	freshListing := listingJSONWithBlocks("REV-Tasks", 500,
		fakeBlock{ID: 502, CWD: ws, Command: "/bin/sh " + filepath.Join(home, LaunchMaterialSignature(dk))},
	)
	tree := treeJSON(502, ws)

	// Simulate reverse race: initial `ls` sees REV-Tasks, then its last auto-closing tab exits
	// so `new tab` fails with "session not found", and provider falls back to `new session` (no --keep-open).
	fakeTern := writeScript(t, t.TempDir(), "fake-tern-rev-race", fmt.Sprintf(`#!/bin/sh
if [ -n "$FAKE_TERN_LOG" ]; then
	printf '%%s\036' "$@" >> "$FAKE_TERN_LOG"
	printf '\n' >> "$FAKE_TERN_LOG"
fi
case "$1" in
--version)
	echo "tern 9.9.9 (fake)"
	;;
ls)
	if [ -f %s ]; then
		cat <<'EOF'
%s
EOF
	else
		cat <<'EOF'
%s
EOF
	fi
	;;
inspect)
	cat <<'EOF'
%s
EOF
	;;
new)
	if [ "$2" = "tab" ]; then
		echo "session REV-Tasks not found" >&2
		exit 1
	elif [ "$2" = "session" ]; then
		: > %s
		echo '{"session":500,"tab":501,"block":502}'
	fi
	;;
rename)
	echo '{"ok":true}'
	;;
*)
	exit 2
	;;
esac
`, shellQuote(recreatedMarker), freshListing, staleListing, tree, shellQuote(recreatedMarker)))

	provider, _, _ := newTestProvider(t, withLocalTern(fakeTern, nil), withLocalAgy("/fake/bin/agy"))
	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil || res.Status != RuntimeStatusCreated {
		t.Fatalf("expected reverse race fallback to succeed, got res=%+v err=%v", res, err)
	}
	var sawTabAttempt, sawSessionFallback bool
	for _, inv := range readInvocations(t, logPath) {
		if len(inv) >= 2 && inv[0] == "new" && inv[1] == "tab" {
			sawTabAttempt = true
		}
		if len(inv) >= 2 && inv[0] == "new" && inv[1] == "session" {
			sawSessionFallback = true
			if slices.Contains(inv, "--keep-open") {
				t.Fatalf("reverse-race fallback new session must NOT pass --keep-open: %v", inv)
			}
		}
	}
	if !sawTabAttempt || !sawSessionFallback {
		t.Fatalf("expected new tab followed by new session fallback, got tab=%v session=%v", sawTabAttempt, sawSessionFallback)
	}
}
