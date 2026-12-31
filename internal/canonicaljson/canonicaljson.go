package canonicaljson

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
)

// Prefix versions the recursive canonical SHA-256 hash format so callers can
// distinguish newly stored hashes from legacy unprefixed hashes.
const Prefix = "c1:"

// Marshal re-encodes raw JSON into a compact, recursively key-sorted form
// while preserving exact number representations via UseNumber.
func Marshal(raw []byte) ([]byte, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = []byte("{}")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("trailing JSON data")
		}
		return nil, err
	}
	return json.Marshal(v)
}

// Hash returns the versioned SHA-256 digest ("c1:<hex>") of the recursively
// canonicalized JSON value.
func Hash(raw []byte) (string, error) {
	canon, err := Marshal(raw)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canon)
	return Prefix + hex.EncodeToString(sum[:]), nil
}

// IsCanonical reports whether stored uses the versioned canonical hash prefix
// followed by a non-empty digest.
func IsCanonical(stored string) bool {
	return len(stored) > len(Prefix) && stored[:len(Prefix)] == Prefix
}
