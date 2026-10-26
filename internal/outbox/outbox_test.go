package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/storage"
)

func openTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open outbox: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, dir
}

func sendArgs(target string, marker int) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"format":"amg.message.v1","target":%q,"content":"hello %d","data":{"big":9007199254740993,"marker":%d}}`, target, marker, marker))
}

func enqueue(t *testing.T, store *Store, target string, marker int, operationID string) EnqueueResult {
	t.Helper()
	result, err := store.Enqueue(context.Background(), EnqueueRequest{
		SessionID:   "sess-1",
		Tool:        SendTool,
		OperationID: operationID,
		Args:        sendArgs(target, marker),
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return result
}

func TestEnqueuePersistsPendingEntry(t *testing.T) {
	store, dir := openTestStore(t)
	result := enqueue(t, store, "inbox.inb_1", 1, "")
	entry := result.Entry
	if entry.State != StatePending {
		t.Fatalf("state = %q, want pending", entry.State)
	}
	if entry.OperationID == "" {
		t.Fatal("operation id was not assigned")
	}
	if entry.Target != "inbox.inb_1" {
		t.Fatalf("target = %q", entry.Target)
	}
	if entry.PayloadHash != PayloadHash(entry.Payload) {
		t.Fatalf("payload hash %q does not match the stored payload", entry.PayloadHash)
	}
	if !strings.Contains(entry.Payload, "9007199254740993") {
		t.Fatalf("payload lost the large integer literal: %s", entry.Payload)
	}
	if entry.FirstAttemptAt != nil {
		t.Fatal("a never-attempted entry must not carry a first attempt time")
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// A later process sees the same durable pending entry and its identity.
	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	entries, err := reopened.Entries(context.Background())
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(entries))
	}
	if entries[0].OperationID != entry.OperationID || entries[0].State != StatePending {
		t.Fatalf("reopened entry = %+v, want same operation %q pending", entries[0], entry.OperationID)
	}
}

func TestEnqueueDuplicateOperation(t *testing.T) {
	store, _ := openTestStore(t)
	first := enqueue(t, store, "inbox.inb_1", 7, "op-fixed")

	duplicate, err := store.Enqueue(context.Background(), EnqueueRequest{
		SessionID:   "sess-1",
		Tool:        SendTool,
		OperationID: "op-fixed",
		Args:        sendArgs("inbox.inb_1", 7),
	})
	if err != nil {
		t.Fatalf("duplicate enqueue: %v", err)
	}
	if !duplicate.Duplicate || duplicate.Entry.ID != first.Entry.ID {
		t.Fatalf("duplicate = %+v, want the existing entry %q", duplicate, first.Entry.ID)
	}

	_, err = store.Enqueue(context.Background(), EnqueueRequest{
		SessionID:   "sess-1",
		Tool:        SendTool,
		OperationID: "op-fixed",
		Args:        sendArgs("inbox.inb_1", 8),
	})
	if !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("different content under the same operation id = %v, want ErrOperationConflict", err)
	}
	entries, err := store.Entries(context.Background())
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want the queue unchanged at 1", len(entries))
	}
}

func TestEnqueueRejectsInvalidPayloadWithoutWriting(t *testing.T) {
	store, _ := openTestStore(t)
	cases := map[string]json.RawMessage{
		"missing content": json.RawMessage(`{"format":"amg.message.v1","target":"inbox.inb_1"}`),
		"wrong format":    json.RawMessage(`{"format":"amg.message.v2","target":"inbox.inb_1","content":"x"}`),
		"missing target":  json.RawMessage(`{"format":"amg.message.v1","content":"x"}`),
		"forged sender":   json.RawMessage(`{"format":"amg.message.v1","target":"inbox.inb_1","content":"x","from":"sess-other"}`),
		"non-object data": json.RawMessage(`{"format":"amg.message.v1","target":"inbox.inb_1","content":"x","data":[1]}`),
		"not an object":   json.RawMessage(`[1,2]`),
	}
	for name, args := range cases {
		_, err := store.Enqueue(context.Background(), EnqueueRequest{SessionID: "sess-1", Tool: SendTool, Args: args})
		if !errors.Is(err, ErrInvalidSendRequest) {
			t.Errorf("%s: err = %v, want ErrInvalidSendRequest", name, err)
		}
	}
	entries, err := store.Entries(context.Background())
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("queue changed by rejected payloads: %d entries", len(entries))
	}
	if _, err := store.Enqueue(context.Background(), EnqueueRequest{SessionID: "", Tool: SendTool, Args: sendArgs("inbox.inb_1", 1)}); !errors.Is(err, ErrMissingSession) {
		t.Fatalf("missing session = %v, want ErrMissingSession", err)
	}
	if _, err := store.Enqueue(context.Background(), EnqueueRequest{SessionID: "sess-1", Tool: "amg_apps", Args: sendArgs("inbox.inb_1", 1)}); !errors.Is(err, ErrUnsupportedTool) {
		t.Fatalf("unsupported tool = %v, want ErrUnsupportedTool", err)
	}
}

func TestEnqueueRespectsDocumentLimit(t *testing.T) {
	store, _ := openTestStore(t)
	blob := strings.Repeat("x", 300<<10)
	args := json.RawMessage(fmt.Sprintf(`{"format":"amg.message.v1","target":"inbox.inb_1","content":%q}`, blob))
	var sizeErr error
	accepted := 0
	for range 10 {
		_, err := store.Enqueue(context.Background(), EnqueueRequest{SessionID: "sess-1", Tool: SendTool, Args: args})
		if err == nil {
			accepted++
			continue
		}
		sizeErr = err
		break
	}
	if sizeErr == nil || !errors.Is(sizeErr, ErrQueueFull) {
		t.Fatalf("oversized enqueue = %v, want ErrQueueFull", sizeErr)
	}
	entries, err := store.Entries(context.Background())
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	if len(entries) != accepted {
		t.Fatalf("entries = %d, accepted = %d: the refused enqueue was written anyway", len(entries), accepted)
	}
}

func TestCorruptQueueFailsClosed(t *testing.T) {
	store, dir := openTestStore(t)
	enqueue(t, store, "inbox.inb_1", 1, "")
	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	docs, err := filepath.Glob(filepath.Join(dir, "docs", "*", "*.json"))
	if err != nil || len(docs) != 1 {
		t.Fatalf("expected exactly one queue document, found %v (err %v)", docs, err)
	}
	docPath := docs[0]
	raw, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("read queue document: %v", err)
	}
	corrupt := strings.Replace(string(raw), `"state":"pending"`, `"state":"pundinh"`, 1)
	if corrupt == string(raw) {
		t.Fatalf("queue document does not carry the expected state literal: %s", raw)
	}
	if err := os.WriteFile(docPath, []byte(corrupt), 0o600); err != nil {
		t.Fatalf("corrupt the queue document: %v", err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if _, err := reopened.Entries(context.Background()); !errors.Is(err, model.ErrDocCorrupt) {
		t.Fatalf("entries from a corrupt queue = %v, want ErrDocCorrupt", err)
	}
	if _, err := reopened.Enqueue(context.Background(), EnqueueRequest{SessionID: "sess-1", Tool: SendTool, Args: sendArgs("inbox.inb_1", 2)}); !errors.Is(err, model.ErrDocCorrupt) {
		t.Fatalf("enqueue into a corrupt queue = %v, want ErrDocCorrupt", err)
	}
}

func TestForeignFormatVersionFailsClosed(t *testing.T) {
	dir := t.TempDir()
	engine, err := storage.OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	docs, err := engine.App(namespace)
	if err != nil {
		t.Fatalf("bind namespace: %v", err)
	}
	if _, err := docs.Commit(context.Background(), docName, model.RevisionAbsent, json.RawMessage(`{"format_version":99,"entries":[]}`)); err != nil {
		t.Fatalf("seed foreign document: %v", err)
	}
	if err := engine.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("open outbox: %v", err)
	}
	defer store.Close()
	if _, err := store.Entries(context.Background()); !errors.Is(err, ErrFormatVersion) {
		t.Fatalf("entries from a foreign-version queue = %v, want ErrFormatVersion", err)
	}
}

// TestHelperOutboxProcess is the second process for the lock test. It only acts
// when this test binary is re-executed with AMG_OUTBOX_HELPER set.
func TestHelperOutboxProcess(t *testing.T) {
	if os.Getenv("AMG_OUTBOX_HELPER") != "hold" {
		t.Skip("helper process only")
	}
	store, err := Open(os.Getenv("AMG_OUTBOX_DIR"))
	if err != nil {
		fmt.Printf("OPENERR:%v\n", err)
		os.Exit(1)
	}
	fmt.Println("READY")
	_, _ = os.Stdin.Read(make([]byte, 1))
	_ = store.Close()
}

func TestSecondProcessRejected(t *testing.T) {
	if _, err := exec.LookPath(os.Args[0]); err != nil {
		t.Skipf("cannot re-execute the test binary: %v", err)
	}
	dir := t.TempDir()

	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperOutboxProcess$")
	cmd.Env = append(os.Environ(), "AMG_OUTBOX_HELPER=hold", "AMG_OUTBOX_DIR="+dir)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()
	ready := make([]byte, len("READY\n"))
	if _, err := io.ReadFull(stdout, ready); err != nil || string(ready) != "READY\n" {
		t.Fatalf("helper did not report READY: %q, %v", ready, err)
	}
	if _, err := Open(dir); !errors.Is(err, storage.ErrEngineLocked) {
		t.Fatalf("second process on the same directory = %v, want ErrEngineLocked", err)
	}
}

func TestStatusViewHidesPayload(t *testing.T) {
	store, _ := openTestStore(t)
	enqueue(t, store, "inbox.inb_1", 1, "")
	entries, err := store.Entries(context.Background())
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	view := entries[0].View()
	encoded, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal view: %v", err)
	}
	if strings.Contains(string(encoded), "hello 1") {
		t.Fatalf("view leaked the payload: %s", encoded)
	}
	if view.PayloadBytes == 0 || view.PayloadHash == "" {
		t.Fatalf("view lost the payload identity: %s", encoded)
	}
}

func TestMarkAttemptIsDurable(t *testing.T) {
	store, dir := openTestStore(t)
	entry := enqueue(t, store, "inbox.inb_1", 1, "").Entry
	attemptedAt := time.Now().Add(-time.Minute).UTC()
	if _, err := store.Update(context.Background(), entry.ID, func(e *Entry) error {
		e.State = StateUnknown
		e.FirstAttemptAt = &attemptedAt
		return nil
	}); err != nil {
		t.Fatalf("update: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	entries, err := reopened.Entries(context.Background())
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	if entries[0].FirstAttemptAt == nil || !entries[0].FirstAttemptAt.Equal(attemptedAt) {
		t.Fatalf("first attempt was not durable: %+v", entries[0].FirstAttemptAt)
	}
}

func TestEnqueueIdentityIsSessionPlusOperation(t *testing.T) {
	store, _ := openTestStore(t)
	args := sendArgs("inbox.inb_1", 1)
	first, err := store.Enqueue(context.Background(), EnqueueRequest{SessionID: "sender", Tool: SendTool, OperationID: "shared-op", Args: args})
	if err != nil {
		t.Fatalf("enqueue sender: %v", err)
	}
	// Core scopes the transport identity to the session, so another session using
	// the same id is a different operation, not a duplicate of the first one.
	second, err := store.Enqueue(context.Background(), EnqueueRequest{SessionID: "sender2", Tool: SendTool, OperationID: "shared-op", Args: args})
	if err != nil {
		t.Fatalf("enqueue sender2: %v", err)
	}
	if second.Duplicate || second.Entry.ID == first.Entry.ID {
		t.Fatalf("second session's send was treated as a duplicate: %+v", second)
	}
	entries, err := store.Entries(context.Background())
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	if len(entries) != 2 || entries[0].SessionID != "sender" || entries[1].SessionID != "sender2" {
		t.Fatalf("entries = %+v, want one per session", entries)
	}
	// The same session reusing the id for different content is still a conflict.
	if _, err := store.Enqueue(context.Background(), EnqueueRequest{SessionID: "sender", Tool: SendTool, OperationID: "shared-op", Args: sendArgs("inbox.inb_1", 2)}); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("same session, same operation, different content = %v, want ErrOperationConflict", err)
	}
}

func TestPayloadHashCoversStoredAndReplayedBytes(t *testing.T) {
	store, _ := openTestStore(t)
	raw := `{"format":"amg.message.v1","target":"inbox.inb_1","content":"a<b&c>d","data":{"id":9007199254740993,"note":"\u00e9"}}`
	entry, err := store.Enqueue(context.Background(), EnqueueRequest{SessionID: "sess-1", Tool: SendTool, Args: json.RawMessage(raw)})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if entry.Entry.Payload != raw {
		t.Fatalf("stored payload was rewritten:\n got %q\nwant %q", entry.Entry.Payload, raw)
	}
	if entry.Entry.PayloadHash != PayloadHash(raw) {
		t.Fatalf("hash %q does not cover the stored bytes", entry.Entry.PayloadHash)
	}
	reopened, err := Open(store.Dir())
	if err == nil {
		reopened.Close()
		t.Fatal("second open must be refused while the first holds the lock")
	}
	// The stored bytes survive the document round-trip unchanged, so the replayed
	// request is exactly what the hash covers.
	entries, err := store.Entries(context.Background())
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	if entries[0].Payload != raw || PayloadHash(entries[0].Payload) != entry.Entry.PayloadHash {
		t.Fatalf("round-trip changed the payload: %q", entries[0].Payload)
	}
}

func TestPruneRemovesOnlyTerminalEntries(t *testing.T) {
	store, _ := openTestStore(t)
	confirmed := enqueue(t, store, "inbox.inb_1", 1, "").Entry
	failure := enqueue(t, store, "inbox.inb_1", 2, "").Entry
	pending := enqueue(t, store, "inbox.inb_1", 3, "").Entry
	if _, err := store.Update(context.Background(), confirmed.ID, func(e *Entry) error { e.State = StateConfirmed; return nil }); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if _, err := store.Update(context.Background(), failure.ID, func(e *Entry) error { e.State = StateFailure; e.LastError = "rejected"; return nil }); err != nil {
		t.Fatalf("fail: %v", err)
	}
	result, err := store.Prune(context.Background())
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if result.Removed != 2 || result.Counts[StatePending] != 1 {
		t.Fatalf("prune = %+v, want two removed and one pending left", result)
	}
	entries, err := store.Entries(context.Background())
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	if len(entries) != 1 || entries[0].ID != pending.ID {
		t.Fatalf("entries after prune = %+v", entries)
	}
}
