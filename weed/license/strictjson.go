package license

import (
	"errors"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

// Protocol v1 JSON limits, identical to the vendor issuer.
const (
	maxJSONDepth       = 8
	maxJSONKeyUnits    = 128
	maxJSONStringUnits = 4096
	maxJSONNumberChars = 20
)

var errJSON = errors.New("invalid protocol v1 JSON")

// parseStrictJSON parses a protocol v1 JSON object. Objects become
// map[string]interface{}, arrays []interface{}, numbers int64. It rejects
// invalid UTF-8, duplicate keys, fractions, exponents, non-finite numbers,
// overlong numbers, keys or strings, lone surrogates and nesting deeper
// than 8 (scalars count as a level).
func parseStrictJSON(data []byte) (map[string]interface{}, error) {
	if !utf8.Valid(data) {
		return nil, errJSON
	}
	p := jsonParser{data: data}
	p.skipSpace()
	if p.peek() != '{' {
		return nil, errJSON
	}
	value, err := p.value(1)
	if err != nil {
		return nil, err
	}
	p.skipSpace()
	if p.pos != len(p.data) {
		return nil, errJSON
	}
	return value.(map[string]interface{}), nil
}

type jsonParser struct {
	data    []byte
	pos     int
	scratch []byte
}

func (p *jsonParser) peek() byte {
	if p.pos < len(p.data) {
		return p.data[p.pos]
	}
	return 0
}

func (p *jsonParser) skipSpace() {
	for p.pos < len(p.data) {
		switch p.data[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func (p *jsonParser) value(depth int) (interface{}, error) {
	if depth > maxJSONDepth {
		return nil, errJSON
	}
	p.skipSpace()
	switch c := p.peek(); {
	case c == '{':
		return p.object(depth)
	case c == '[':
		return p.array(depth)
	case c == '"':
		s, err := p.str(maxJSONStringUnits)
		if err != nil {
			return nil, err
		}
		return s, nil
	case c == '-' || (c >= '0' && c <= '9'):
		return p.number()
	case c == 't':
		return true, p.literal("true")
	case c == 'f':
		return false, p.literal("false")
	case c == 'n':
		return nil, p.literal("null")
	default:
		return nil, errJSON
	}
}

func (p *jsonParser) literal(word string) error {
	if len(p.data)-p.pos < len(word) || string(p.data[p.pos:p.pos+len(word)]) != word {
		return errJSON
	}
	p.pos += len(word)
	return nil
}

func (p *jsonParser) object(depth int) (interface{}, error) {
	p.pos++ // '{'
	obj := make(map[string]interface{}, 8)
	p.skipSpace()
	if p.peek() == '}' {
		p.pos++
		return obj, nil
	}
	for {
		p.skipSpace()
		if p.peek() != '"' {
			return nil, errJSON
		}
		key, err := p.str(maxJSONKeyUnits)
		if err != nil {
			return nil, err
		}
		if _, dup := obj[key]; dup {
			return nil, errJSON
		}
		p.skipSpace()
		if p.peek() != ':' {
			return nil, errJSON
		}
		p.pos++
		v, err := p.value(depth + 1)
		if err != nil {
			return nil, err
		}
		obj[key] = v
		p.skipSpace()
		switch p.peek() {
		case ',':
			p.pos++
		case '}':
			p.pos++
			return obj, nil
		default:
			return nil, errJSON
		}
	}
}

func (p *jsonParser) array(depth int) (interface{}, error) {
	p.pos++ // '['
	arr := []interface{}{}
	p.skipSpace()
	if p.peek() == ']' {
		p.pos++
		return arr, nil
	}
	for {
		v, err := p.value(depth + 1)
		if err != nil {
			return nil, err
		}
		arr = append(arr, v)
		p.skipSpace()
		switch p.peek() {
		case ',':
			p.pos++
		case ']':
			p.pos++
			return arr, nil
		default:
			return nil, errJSON
		}
	}
}

// number accepts only integers: -?(0|[1-9][0-9]*), at most 20 characters
// including the sign, within int64.
func (p *jsonParser) number() (interface{}, error) {
	start := p.pos
	if p.peek() == '-' {
		p.pos++
	}
	switch c := p.peek(); {
	case c == '0':
		p.pos++
	case c >= '1' && c <= '9':
		for c := p.peek(); c >= '0' && c <= '9'; c = p.peek() {
			p.pos++
		}
	default:
		return nil, errJSON
	}
	if c := p.peek(); c == '.' || c == 'e' || c == 'E' || (c >= '0' && c <= '9') {
		return nil, errJSON
	}
	if p.pos-start > maxJSONNumberChars {
		return nil, errJSON
	}
	n, err := parseInt64Bytes(p.data[start:p.pos])
	if err != nil {
		return nil, errJSON
	}
	return n, nil
}

// parseInt64Bytes parses a validated integer byte slice without allocating a string.
func parseInt64Bytes(b []byte) (int64, error) {
	neg := b[0] == '-'
	if neg {
		b = b[1:]
	}
	var u uint64
	for _, c := range b {
		if u > (1<<63)/10 {
			return strconv.ParseInt(string(b), 10, 64)
		}
		u = u*10 + uint64(c-'0')
	}
	if neg {
		if u > 1<<63 {
			return 0, errJSON
		}
		return -int64(u), nil
	}
	if u >= 1<<63 {
		return 0, errJSON
	}
	return int64(u), nil
}

// str parses a JSON string token and enforces the UTF-16 code unit limit.
// Fast-paths unescaped strings directly from p.data with zero scratch allocation.
func (p *jsonParser) str(maxUnits int) (string, error) {
	p.pos++ // opening quote
	start := p.pos
	units := 0
	for p.pos < len(p.data) {
		c := p.data[p.pos]
		if c == '"' {
			s := string(p.data[start:p.pos])
			p.pos++
			return s, nil
		}
		if c < 0x20 {
			return "", errJSON
		}
		if c == '\\' {
			break
		}
		if c < 0x80 {
			units++
			p.pos++
		} else {
			r, size := utf8.DecodeRune(p.data[p.pos:])
			if r > 0xFFFF {
				units += 2
			} else {
				units++
			}
			p.pos += size
		}
		if units > maxUnits {
			return "", errJSON
		}
	}
	if p.pos >= len(p.data) {
		return "", errJSON
	}
	// Escaped path: reuse p.scratch as UTF-8 byte buffer.
	p.scratch = append(p.scratch[:0], p.data[start:p.pos]...)
	for {
		if p.pos >= len(p.data) {
			return "", errJSON
		}
		c := p.data[p.pos]
		switch {
		case c == '"':
			p.pos++
			return string(p.scratch), nil
		case c < 0x20:
			return "", errJSON
		case c == '\\':
			r, err := p.escape()
			if err != nil {
				return "", err
			}
			if r > 0xFFFF {
				units += 2
			} else {
				units++
			}
			if units > maxUnits {
				return "", errJSON
			}
			p.scratch = utf8.AppendRune(p.scratch, r)
		case c < 0x80:
			units++
			if units > maxUnits {
				return "", errJSON
			}
			p.scratch = append(p.scratch, c)
			p.pos++
		default:
			r, size := utf8.DecodeRune(p.data[p.pos:])
			if r > 0xFFFF {
				units += 2
			} else {
				units++
			}
			if units > maxUnits {
				return "", errJSON
			}
			p.scratch = append(p.scratch, p.data[p.pos:p.pos+size]...)
			p.pos += size
		}
	}
}

func (p *jsonParser) escape() (rune, error) {
	p.pos++ // backslash
	if p.pos >= len(p.data) {
		return 0, errJSON
	}
	c := p.data[p.pos]
	p.pos++
	switch c {
	case '"', '\\', '/':
		return rune(c), nil
	case 'b':
		return '\b', nil
	case 'f':
		return '\f', nil
	case 'n':
		return '\n', nil
	case 'r':
		return '\r', nil
	case 't':
		return '\t', nil
	case 'u':
		r, err := p.hex4()
		if err != nil {
			return 0, err
		}
		if !utf16.IsSurrogate(r) {
			return r, nil
		}
		if r >= 0xDC00 || len(p.data)-p.pos < 6 || p.data[p.pos] != '\\' || p.data[p.pos+1] != 'u' {
			return 0, errJSON
		}
		p.pos += 2
		low, err := p.hex4()
		if err != nil {
			return 0, err
		}
		combined := utf16.DecodeRune(r, low)
		if combined == utf8.RuneError {
			return 0, errJSON
		}
		return combined, nil
	default:
		return 0, errJSON
	}
}

func (p *jsonParser) hex4() (rune, error) {
	if len(p.data)-p.pos < 4 {
		return 0, errJSON
	}
	var r rune
	for _, c := range p.data[p.pos : p.pos+4] {
		r <<= 4
		switch {
		case c >= '0' && c <= '9':
			r |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			r |= rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			r |= rune(c-'A') + 10
		default:
			return 0, errJSON
		}
	}
	p.pos += 4
	return r, nil
}

// utf16Len counts UTF-16 code units, the unit of every protocol v1 length.
func utf16Len(s string) int {
	n := 0
	for _, r := range s {
		if r > 0xFFFF {
			n += 2
		} else {
			n++
		}
	}
	return n
}
