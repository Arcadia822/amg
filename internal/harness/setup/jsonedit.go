package setup

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// memberSpan is one member of a JSON object: its decoded key and the byte
// ranges of the key and value in the source document.
type memberSpan struct {
	key      string
	keyStart int
	keyEnd   int
	valStart int
	valEnd   int
}

type jsonScanner struct {
	src []byte
	i   int
}

func (s *jsonScanner) skipSpace() {
	for s.i < len(s.src) {
		switch s.src[s.i] {
		case ' ', '\t', '\r', '\n':
			s.i++
		default:
			return
		}
	}
}

func (s *jsonScanner) skipString() error {
	if s.i >= len(s.src) || s.src[s.i] != '"' {
		return fmt.Errorf("expected string at byte %d", s.i)
	}
	s.i++
	for s.i < len(s.src) {
		switch s.src[s.i] {
		case '\\':
			s.i += 2
		case '"':
			s.i++
			return nil
		default:
			s.i++
		}
	}
	return fmt.Errorf("unterminated string starting before byte %d", s.i)
}

func (s *jsonScanner) skipLiteral(lit string) error {
	if !bytes.HasPrefix(s.src[s.i:], []byte(lit)) {
		return fmt.Errorf("expected %s at byte %d", lit, s.i)
	}
	s.i += len(lit)
	return nil
}

// skipValue advances past exactly one JSON value.
func (s *jsonScanner) skipValue() error {
	s.skipSpace()
	if s.i >= len(s.src) {
		return fmt.Errorf("unexpected end of document")
	}
	switch c := s.src[s.i]; c {
	case '"':
		return s.skipString()
	case '{', '[':
		depth := 0
		for s.i < len(s.src) {
			switch s.src[s.i] {
			case '"':
				if err := s.skipString(); err != nil {
					return err
				}
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					s.i++
					return nil
				}
			}
			s.i++
		}
		return fmt.Errorf("unterminated container starting before byte %d", s.i)
	case 't':
		return s.skipLiteral("true")
	case 'f':
		return s.skipLiteral("false")
	case 'n':
		return s.skipLiteral("null")
	default:
		start := s.i
		for s.i < len(s.src) {
			ch := s.src[s.i]
			if (ch >= '0' && ch <= '9') || ch == '-' || ch == '+' || ch == '.' || ch == 'e' || ch == 'E' {
				s.i++
				continue
			}
			break
		}
		if s.i == start {
			return fmt.Errorf("unexpected character %q at byte %d", s.src[s.i], s.i)
		}
		return nil
	}
}

// objectSpans parses the JSON object at src[start], skipping leading
// whitespace, and returns its members, the offset of the opening brace and the
// offset just past the closing brace.
func objectSpans(src []byte, start int) ([]memberSpan, int, int, error) {
	s := &jsonScanner{src: src, i: start}
	s.skipSpace()
	if s.i >= len(src) || src[s.i] != '{' {
		return nil, 0, 0, fmt.Errorf("expected object at byte %d", s.i)
	}
	objStart := s.i
	s.i++
	var members []memberSpan
	for {
		s.skipSpace()
		if s.i >= len(src) {
			return nil, 0, 0, fmt.Errorf("unterminated object")
		}
		if src[s.i] == '}' {
			return members, objStart, s.i + 1, nil
		}
		if len(members) > 0 {
			if src[s.i] != ',' {
				return nil, 0, 0, fmt.Errorf("expected ',' at byte %d", s.i)
			}
			s.i++
			s.skipSpace()
		}
		keyStart := s.i
		if err := s.skipString(); err != nil {
			return nil, 0, 0, err
		}
		keyEnd := s.i
		var key string
		if err := json.Unmarshal(src[keyStart:keyEnd], &key); err != nil {
			return nil, 0, 0, fmt.Errorf("invalid object key at byte %d: %w", keyStart, err)
		}
		s.skipSpace()
		if s.i >= len(src) || src[s.i] != ':' {
			return nil, 0, 0, fmt.Errorf("expected ':' at byte %d", s.i)
		}
		s.i++
		s.skipSpace()
		valStart := s.i
		if err := s.skipValue(); err != nil {
			return nil, 0, 0, err
		}
		members = append(members, memberSpan{key: key, keyStart: keyStart, keyEnd: keyEnd, valStart: valStart, valEnd: s.i})
	}
}

// rootMembers returns the members of the document's top-level object together
// with that object's real byte range, which starts at the opening brace even
// when the document begins with whitespace.
func rootMembers(src []byte) ([]memberSpan, int, int, error) {
	return objectSpans(src, 0)
}

func findMember(members []memberSpan, key string) (memberSpan, bool) {
	for _, m := range members {
		if m.key == key {
			return m, true
		}
	}
	return memberSpan{}, false
}

// arrayElement is one element of a JSON array: its byte range.
type arrayElement struct {
	start int
	end   int
}

// arraySpans parses the JSON array at src[start], returning each element and
// the offsets of the opening bracket and just past the closing bracket.
func arraySpans(src []byte, start int) ([]arrayElement, int, int, error) {
	s := &jsonScanner{src: src, i: start}
	s.skipSpace()
	if s.i >= len(src) || src[s.i] != '[' {
		return nil, 0, 0, fmt.Errorf("expected array at byte %d", s.i)
	}
	arrStart := s.i
	s.i++
	elements := []arrayElement{}
	for {
		s.skipSpace()
		if s.i >= len(src) {
			return nil, 0, 0, fmt.Errorf("unterminated array")
		}
		if src[s.i] == ']' {
			return elements, arrStart, s.i + 1, nil
		}
		if len(elements) > 0 {
			if src[s.i] != ',' {
				return nil, 0, 0, fmt.Errorf("expected ',' at byte %d", s.i)
			}
			s.i++
			s.skipSpace()
		}
		elementStart := s.i
		if err := s.skipValue(); err != nil {
			return nil, 0, 0, err
		}
		elements = append(elements, arrayElement{start: elementStart, end: s.i})
	}
}

// arrayLocation is a parsed array member: its elements, the byte offsets of
// its brackets, and the indentation its elements use.
type arrayLocation struct {
	elements []arrayElement
	arrStart int
	arrEnd   int
	indent   string
	unit     string
}

// arrayAtPath resolves the array stored at pointer. A missing member or parent
// reports errMissing so callers can create it.
func arrayAtPath(src []byte, pointer []string) (arrayLocation, error) {
	if len(pointer) == 0 {
		return arrayLocation{}, fmt.Errorf("empty array path")
	}
	parent, parentStart, _, err := objectAt(src, pointer[:len(pointer)-1])
	if err != nil {
		return arrayLocation{}, err
	}
	m, ok := findMember(parent, pointer[len(pointer)-1])
	if !ok {
		return arrayLocation{}, errMissing
	}
	elements, arrStart, arrEnd, err := arraySpans(src, m.valStart)
	if err != nil {
		return arrayLocation{}, fmt.Errorf("member %q is not an array: %w", pointer[len(pointer)-1], err)
	}
	indent, unit := arrayIndent(src, m.keyStart, parentStart, parent, elements)
	return arrayLocation{elements: elements, arrStart: arrStart, arrEnd: arrEnd, indent: indent, unit: unit}, nil
}

// arrayIndent derives the element indentation from an existing element when
// there is one, and otherwise from the parent object's own indentation step.
func arrayIndent(src []byte, keyStart, parentStart int, parent []memberSpan, elements []arrayElement) (string, string) {
	parentUnit := indentUnit(src, parentStart, parent)
	keyIndent := indentOf(src, keyStart)
	if len(elements) > 0 {
		elementIndent := indentOf(src, elements[0].start)
		if len(elementIndent) > len(keyIndent) && strings.HasPrefix(elementIndent, keyIndent) {
			return elementIndent, elementIndent[len(keyIndent):]
		}
	}
	return keyIndent + parentUnit, parentUnit
}

// insertArrayElement appends item to a parsed array, matching the array's own
// one-line or multi-line layout and leaving every other byte untouched.
func insertArrayElement(src []byte, loc arrayLocation, item []byte) []byte {
	compact := !bytes.ContainsRune(src[loc.arrStart:loc.arrEnd], '\n')
	var b bytes.Buffer
	if len(loc.elements) == 0 {
		b.Write(src[:loc.arrStart+1])
		if compact {
			b.Write(item)
		} else {
			b.WriteString("\n")
			b.WriteString(loc.indent)
			b.Write(indentJSON(item, loc.indent, loc.unit))
			b.WriteString("\n")
			b.WriteString(indentOf(src, loc.arrStart))
		}
		b.Write(src[loc.arrEnd-1:])
		return b.Bytes()
	}
	last := loc.elements[len(loc.elements)-1]
	b.Write(src[:last.end])
	if compact {
		b.WriteString(", ")
		b.Write(item)
	} else {
		b.WriteString(",\n")
		b.WriteString(loc.indent)
		b.Write(indentJSON(item, loc.indent, loc.unit))
	}
	b.Write(src[last.end:])
	return b.Bytes()
}

// replaceArrayElement replaces one element in place, keeping the separator and
// the indentation of the line it occupies.
func replaceArrayElement(src []byte, loc arrayLocation, index int, item []byte) []byte {
	element := loc.elements[index]
	text := item
	if indentOf(src, element.start) == loc.indent {
		text = indentJSON(item, loc.indent, loc.unit)
	}
	var b bytes.Buffer
	b.Write(src[:element.start])
	b.Write(text)
	b.Write(src[element.end:])
	return b.Bytes()
}

// deleteArrayElement removes one element and its separator, preserving the
// remaining elements' own lines.
func deleteArrayElement(src []byte, loc arrayLocation, index int) []byte {
	var b bytes.Buffer
	switch {
	case len(loc.elements) == 1:
		b.Write(src[:loc.arrStart+1])
		b.Write(src[loc.arrEnd-1:])
	case index > 0:
		b.Write(src[:loc.elements[index-1].end])
		b.Write(src[loc.elements[index].end:])
	default:
		b.Write(src[:loc.elements[0].start])
		b.Write(src[loc.elements[1].start:])
	}
	return b.Bytes()
}

// objectAt resolves the object at the given member path, returning its members
// and the byte range of the object itself. The root range starts at the real
// opening brace, so a document that begins with whitespace keeps it.
func objectAt(src []byte, path []string) (members []memberSpan, objStart, objEnd int, err error) {
	members, objStart, objEnd, err = rootMembers(src)
	if err != nil {
		return nil, 0, 0, err
	}
	for _, key := range path {
		m, ok := findMember(members, key)
		if !ok {
			return nil, 0, 0, errMissing
		}
		members, objStart, objEnd, err = objectSpans(src, m.valStart)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("member %q is not an object: %w", key, err)
		}
	}
	return members, objStart, objEnd, nil
}

var errMissing = fmt.Errorf("member path does not exist")

// pathValue returns the raw JSON text of the value at path.
func pathValue(src []byte, path []string) ([]byte, bool, error) {
	if len(path) == 0 {
		return nil, false, fmt.Errorf("empty member path")
	}
	parent, _, _, err := objectAt(src, path[:len(path)-1])
	if err != nil {
		return nil, false, err
	}
	m, ok := findMember(parent, path[len(path)-1])
	if !ok {
		return nil, false, nil
	}
	return src[m.valStart:m.valEnd], true, nil
}

// indentUnit infers the indentation step between an object and its members,
// falling back to two spaces when the document is written on one line.
func indentUnit(src []byte, objStart int, members []memberSpan) string {
	if len(members) == 0 {
		return "  "
	}
	parent := indentOf(src, objStart)
	member := indentOf(src, members[0].keyStart)
	if len(member) > len(parent) && strings.HasPrefix(member, parent) {
		return member[len(parent):]
	}
	return "  "
}

// indentJSON re-indents compact JSON so each line begins with prefix.
func indentJSON(value []byte, prefix, unit string) []byte {
	var out bytes.Buffer
	if err := json.Indent(&out, value, prefix, unit); err != nil {
		return value
	}
	return out.Bytes()
}

func quoteKey(key string) []byte {
	b, err := json.Marshal(key)
	if err != nil {
		return []byte(`""`)
	}
	return b
}

// insertMember adds key: value to the object at path (empty path = document
// root), leaving every other byte untouched.
func insertMember(src []byte, path []string, key string, value []byte) ([]byte, error) {
	members, objStart, objEnd, err := objectAt(src, path)
	if err != nil {
		return nil, err
	}
	unit := indentUnit(src, objStart, members)
	parentIndent := indentOf(src, objStart)
	childIndent := parentIndent + unit
	valueText := indentJSON(value, childIndent, unit)

	var b bytes.Buffer
	if len(members) == 0 {
		b.Write(src[:objStart+1])
		b.WriteString("\n")
		b.WriteString(childIndent)
		b.Write(quoteKey(key))
		b.WriteString(": ")
		b.Write(valueText)
		b.WriteString("\n")
		b.WriteString(parentIndent)
		b.Write(src[objEnd-1:])
		return b.Bytes(), nil
	}
	last := members[len(members)-1]
	b.Write(src[:last.valEnd])
	b.WriteString(",\n")
	b.WriteString(childIndent)
	b.Write(quoteKey(key))
	b.WriteString(": ")
	b.Write(valueText)
	b.Write(src[last.valEnd:])
	return b.Bytes(), nil
}

// indentOf returns the leading whitespace of the line that holds pos.
func indentOf(src []byte, pos int) string {
	start := pos
	for start > 0 && src[start-1] != '\n' {
		start--
	}
	end := start
	for end < len(src) && (src[end] == ' ' || src[end] == '\t') {
		end++
	}
	return string(src[start:end])
}

// replaceMember replaces the value of an existing member, preserving the key
// and every separator byte.
func replaceMember(src []byte, path []string, key string, value []byte) ([]byte, error) {
	members, objStart, _, err := objectAt(src, path)
	if err != nil {
		return nil, err
	}
	m, ok := findMember(members, key)
	if !ok {
		return nil, errMissing
	}
	unit := indentUnit(src, objStart, members)
	indent := indentOf(src, m.keyStart)
	valueText := indentJSON(value, indent+unit, unit)

	var b bytes.Buffer
	b.Write(src[:m.valStart])
	b.Write(valueText)
	b.Write(src[m.valEnd:])
	return b.Bytes(), nil
}

// deleteMember removes one member from the object at path, leaving every other
// byte untouched.
func deleteMember(src []byte, path []string, key string) ([]byte, error) {
	members, objStart, objEnd, err := objectAt(src, path)
	if err != nil {
		return nil, err
	}
	idx := -1
	for i, m := range members {
		if m.key == key {
			idx = i
			break
		}
	}
	if idx < 0 {
		return src, errMissing
	}
	var from, to int
	switch {
	case len(members) == 1:
		from, to = objStart+1, objEnd-1
	case idx == 0:
		from, to = members[0].keyStart, members[1].keyStart
	default:
		from, to = members[idx-1].valEnd, members[idx].valEnd
	}
	var b bytes.Buffer
	b.Write(src[:from])
	b.Write(src[to:])
	return b.Bytes(), nil
}

// canonicalJSON re-encodes raw JSON in a stable compact form so two spellings
// of the same value compare equal.
func canonicalJSON(raw []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return json.Marshal(v)
}
