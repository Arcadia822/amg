package canonicaljson

import (
	"strings"
	"testing"
)

func TestHashCanonicalization(t *testing.T) {
	h1, err := Hash([]byte(`{"b":1,"a":2}`))
	if err != nil {
		t.Fatalf("hash failed: %v", err)
	}
	if !strings.HasPrefix(h1, Prefix) {
		t.Fatalf("expected prefix %q, got %q", Prefix, h1)
	}
	if !IsCanonical(h1) {
		t.Fatalf("expected IsCanonical(%q) = true", h1)
	}

	// Top-level key reordering and whitespace differences must match.
	h2, err := Hash([]byte("{\n  \"a\": 2,\n\t\"b\" : 1\n}"))
	if err != nil {
		t.Fatalf("hash failed: %v", err)
	}
	if h1 != h2 {
		t.Fatalf("expected equal hashes for reordered/whitespace JSON: %s vs %s", h1, h2)
	}

	// Deeply nested objects (including inside arrays) must match.
	n1, err := Hash([]byte(`{"z":{"y":2,"x":{"d":4,"c":3}},"arr":[{"b":2,"a":1}]}`))
	if err != nil {
		t.Fatalf("hash failed: %v", err)
	}
	n2, err := Hash([]byte(`{"arr":[{"a":1,"b":2}],"z":{"x":{"c":3,"d":4},"y":2}}`))
	if err != nil {
		t.Fatalf("hash failed: %v", err)
	}
	if n1 != n2 {
		t.Fatalf("expected equal hashes for deeply nested reordered JSON: %s vs %s", n1, n2)
	}

	// Distinct payload must produce a different hash.
	d, err := Hash([]byte(`{"a":2,"b":2}`))
	if err != nil {
		t.Fatalf("hash failed: %v", err)
	}
	if h1 == d {
		t.Fatalf("expected different hashes for different payloads")
	}

	// Array element order must remain significant.
	a1, err := Hash([]byte(`{"arr":[1,2]}`))
	if err != nil {
		t.Fatalf("hash failed: %v", err)
	}
	a2, err := Hash([]byte(`{"arr":[2,1]}`))
	if err != nil {
		t.Fatalf("hash failed: %v", err)
	}
	if a1 == a2 {
		t.Fatalf("expected array order difference to change hash")
	}
}

func TestMarshalPreservesLargeIntegers(t *testing.T) {
	raw1 := []byte(`{"id":9007199254740992}`)
	raw2 := []byte(`{"id":9007199254740993}`)

	m1, err := Marshal(raw1)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	m2, err := Marshal(raw2)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	if string(m1) != `{"id":9007199254740992}` {
		t.Fatalf("large int corrupted: %s", m1)
	}
	if string(m2) != `{"id":9007199254740993}` {
		t.Fatalf("large int corrupted: %s", m2)
	}

	h1, _ := Hash(raw1)
	h2, _ := Hash(raw2)
	if h1 == h2 {
		t.Fatalf("large integers that collapse under float64 must not collide")
	}

	// Exact decimal notation preserved by json.Number.
	mDec, err := Marshal([]byte(`{"n":1.0}`))
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	if string(mDec) != `{"n":1.0}` {
		t.Fatalf("expected 1.0 preserved, got %s", mDec)
	}
}

func TestEmptyAndInvalidJSON(t *testing.T) {
	hEmpty, err := Hash(nil)
	if err != nil {
		t.Fatalf("empty hash failed: %v", err)
	}
	hObj, err := Hash([]byte(`{}`))
	if err != nil {
		t.Fatalf("obj hash failed: %v", err)
	}
	if hEmpty != hObj {
		t.Fatalf("expected empty input to match empty object: %s vs %s", hEmpty, hObj)
	}
	if _, err := Hash([]byte(`{"a":1}{"b":2}`)); err == nil {
		t.Fatalf("expected trailing JSON data to fail")
	}
	if _, err := Hash([]byte(`{invalid}`)); err == nil {
		t.Fatalf("expected invalid JSON to fail")
	}
	if IsCanonical("") || IsCanonical(Prefix) || IsCanonical("deadbeef") {
		t.Fatalf("IsCanonical must reject empty, bare-prefix, and unprefixed hashes")
	}
}
