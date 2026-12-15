// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package securitylake

import (
	"bytes"
	"encoding/json"
	"errors"
	"unicode/utf8"

	"github.com/conduitio/conduit-processor-ocsf-validate/ocsf"
)

// encodeJSON rewrites, in place, the values of obj that ocsf.AvroSchema types
// as strings holding JSON: every value of a generic object (unmapped
// included), json_t values, and objects at or below depth 0. It walks the
// OCSF attributes exactly as AvroSchema does (class at ocsf.AvroObjectDepth,
// one less per object level). Integer and long attributes get an exact
// integer from an integral float64. Anything else is left for Normalize to
// accept or refuse; an attribute the class does not have is refused there.
func encodeJSON(s *ocsf.Schema, attrs map[string]*ocsf.Attribute, obj map[string]any, depth int, path string) error {
	for name, v := range obj {
		a, ok := attrs[name]
		if !ok || v == nil {
			continue
		}
		p := join(path, name)
		if a.IsArray {
			items, ok := v.([]any)
			if !ok {
				continue
			}
			for i, it := range items {
				nv, err := encodeValue(s, a, it, depth, p)
				if err != nil {
					return err
				}
				items[i] = nv
			}
			continue
		}
		nv, err := encodeValue(s, a, v, depth, p)
		if err != nil {
			return err
		}
		obj[name] = nv
	}
	return nil
}

func encodeValue(s *ocsf.Schema, a *ocsf.Attribute, v any, depth int, path string) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch {
	case a.Type == ocsf.TypeObject:
		// Invariant 6: unmapped (and any generic object) keeps every value
		// losslessly as its JSON encoding, keyed as the source gave it.
		m, ok := v.(map[string]any)
		if !ok {
			return v, nil // Normalize refuses a non-object
		}
		out := make(map[string]any, len(m))
		for k, e := range m {
			b, err := marshal(e)
			if err != nil {
				return nil, refuse(CodeSchemaMismatch, "%s.%s: the value cannot be JSON-encoded", path, k)
			}
			out[k] = b
		}
		return out, nil
	case a.IsPrimitive():
		switch s.BaseType(a.Type) {
		case ocsf.TypeJSON:
			b, err := marshal(v)
			if err != nil {
				return nil, refuse(CodeSchemaMismatch, "%s: the value cannot be JSON-encoded", path)
			}
			return b, nil
		case ocsf.TypeInteger, ocsf.TypeLong:
			if f, ok := v.(float64); ok {
				if i, ok := intOf(f); ok {
					return i, nil
				}
			}
		}
		return v, nil
	case depth <= 0:
		// Below ocsf.AvroObjectDepth an object is its JSON encoding.
		if _, ok := v.(map[string]any); !ok {
			return v, nil
		}
		b, err := marshal(v)
		if err != nil {
			return nil, refuse(CodeSchemaMismatch, "%s: the value cannot be JSON-encoded", path)
		}
		return b, nil
	default:
		m, ok := v.(map[string]any)
		if !ok {
			return v, nil
		}
		o, ok := s.Object(a.Type)
		if !ok {
			return v, nil
		}
		if err := encodeJSON(s, o.Attributes, m, depth-1, path); err != nil {
			return nil, err
		}
		return m, nil
	}
}

// marshal is the JSON encoding of v without HTML escaping and without a
// trailing newline; map keys are sorted (encoding/json), json.Number values
// keep their digits.
//
// Invariant 6: encoding/json replaces invalid UTF-8 with U+FFFD, which would
// change the value silently, so a value holding invalid UTF-8 (in a string
// or a key) is refused instead.
func marshal(v any) (string, error) {
	if !validUTF8(v) {
		return "", errInvalidUTF8
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "", err
	}
	return string(bytes.TrimSuffix(buf.Bytes(), []byte("\n"))), nil
}

var errInvalidUTF8 = errors.New("a string is not valid UTF-8")

func validUTF8(v any) bool {
	switch x := v.(type) {
	case string:
		return utf8.ValidString(x)
	case map[string]any:
		for k, e := range x {
			if !utf8.ValidString(k) || !validUTF8(e) {
				return false
			}
		}
	case []any:
		for _, e := range x {
			if !validUTF8(e) {
				return false
			}
		}
	}
	return true
}

func join(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}
