package schema

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

// maxIssues 是一次校验最多报告的问题数。
const maxIssues = 20

// Validator 是预编译的 JSON Schema 校验器，并发安全。
//
// 支持的关键字：type（含类型数组）、properties、required、additionalProperties
// （false 或子 Schema）、items、enum、const、pattern、minLength / maxLength、
// minimum / maximum、minItems / maxItems。其余关键字（format、anyOf 等）忽略，
// 即按“宽松通过”处理，保证外部工具的 Schema 不会因不支持的关键字被拒。
type Validator struct {
	root *rule
}

type rule struct {
	types        []string
	properties   map[string]*rule
	required     []string
	noAdditional bool
	additional   *rule
	items        *rule
	enum         []any
	pattern      *regexp.Regexp
	minLength    *int
	maxLength    *int
	minimum      *float64
	maximum      *float64
	minItems     *int
	maxItems     *int
}

// Compile 编译 JSON Schema。空输入视为接受任意值。
func Compile(raw json.RawMessage) (*Validator, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return &Validator{root: &rule{}}, nil
	}
	var m any
	if err := decode(raw, &m); err != nil {
		return nil, fmt.Errorf("schema: invalid schema JSON: %w", err)
	}
	n, err := compileRule(m, "")
	if err != nil {
		return nil, err
	}
	return &Validator{root: n}, nil
}

// MustCompile 同 Compile，失败时 panic。
func MustCompile(raw json.RawMessage) *Validator {
	v, err := Compile(raw)
	if err != nil {
		panic(err)
	}
	return v
}

// Validate 校验一段 JSON。
func (v *Validator) Validate(data []byte) error {
	var val any
	if err := decode(data, &val); err != nil {
		return &ValidationError{Issues: []Issue{{Path: "/", Message: "not valid JSON: " + err.Error()}}}
	}
	var issues []Issue
	v.root.check("", val, &issues)
	if len(issues) > 0 {
		return &ValidationError{Issues: issues}
	}
	return nil
}

// StrictCompatible 报告 Schema 是否满足 OpenAI 等厂商 strict 模式的要求：
// 每个对象都声明 additionalProperties: false，且全部属性都在 required 中。
// 不满足时应以非 strict 方式发送，否则厂商会直接拒绝请求。
func StrictCompatible(raw json.RawMessage) bool {
	var m any
	if decode(raw, &m) != nil {
		return false
	}
	return strictOK(m)
}

func strictOK(v any) bool {
	m, ok := v.(map[string]any)
	if !ok {
		return true
	}
	if _, isMap := m["additionalProperties"].(map[string]any); isMap {
		return false // map[string]X 类型 strict 模式不支持
	}
	if props, ok := m["properties"].(map[string]any); ok {
		if ap, ok := m["additionalProperties"].(bool); !ok || ap {
			return false
		}
		req := map[string]bool{}
		if r, ok := m["required"].([]any); ok {
			for _, x := range r {
				if s, ok := x.(string); ok {
					req[s] = true
				}
			}
		}
		for k, sub := range props {
			if !req[k] || !strictOK(sub) {
				return false
			}
		}
	}
	if items, ok := m["items"]; ok && !strictOK(items) {
		return false
	}
	return true
}

// Issue 是一处校验问题，Path 为 JSON Pointer。
type Issue struct {
	Path    string
	Message string
}

// ValidationError 汇总全部校验问题。错误文本会回给模型，因此保持简洁可读。
type ValidationError struct {
	Issues []Issue
}

func (e *ValidationError) Error() string {
	parts := make([]string, len(e.Issues))
	for i, is := range e.Issues {
		parts[i] = is.Path + ": " + is.Message
	}
	return "schema validation failed: " + strings.Join(parts, "; ")
}

func decode(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return fmt.Errorf("unexpected data after top-level value")
	}
	return nil
}

// ---- 编译 ----

func compileRule(raw any, path string) (*rule, error) {
	if b, ok := raw.(bool); ok { // true / false schema
		if b {
			return &rule{}, nil
		}
		return &rule{types: []string{"__never__"}}, nil
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("schema: %s: schema must be an object", pathOrRoot(path))
	}
	n := &rule{}
	switch t := m["type"].(type) {
	case string:
		n.types = []string{t}
	case []any:
		for _, x := range t {
			if s, ok := x.(string); ok {
				n.types = append(n.types, s)
			}
		}
	}
	if props, ok := m["properties"].(map[string]any); ok {
		n.properties = make(map[string]*rule, len(props))
		for k, sub := range props {
			c, err := compileRule(sub, path+"/properties/"+escape(k))
			if err != nil {
				return nil, err
			}
			n.properties[k] = c
		}
	}
	if req, ok := m["required"].([]any); ok {
		for _, r := range req {
			if s, ok := r.(string); ok {
				n.required = append(n.required, s)
			}
		}
	}
	switch ap := m["additionalProperties"].(type) {
	case bool:
		n.noAdditional = !ap
	case map[string]any:
		c, err := compileRule(ap, path+"/additionalProperties")
		if err != nil {
			return nil, err
		}
		n.additional = c
	}
	if it, ok := m["items"]; ok {
		c, err := compileRule(it, path+"/items")
		if err != nil {
			return nil, err
		}
		n.items = c
	}
	if e, ok := m["enum"].([]any); ok {
		n.enum = e
	}
	if c, ok := m["const"]; ok {
		n.enum = []any{c}
	}
	if p, ok := m["pattern"].(string); ok {
		re, err := regexp.Compile(p)
		if err != nil {
			return nil, fmt.Errorf("schema: %s: invalid pattern: %w", pathOrRoot(path), err)
		}
		n.pattern = re
	}
	n.minLength = intKw(m, "minLength")
	n.maxLength = intKw(m, "maxLength")
	n.minItems = intKw(m, "minItems")
	n.maxItems = intKw(m, "maxItems")
	n.minimum = numKw(m, "minimum")
	n.maximum = numKw(m, "maximum")
	return n, nil
}

func numKw(m map[string]any, k string) *float64 {
	if n, ok := m[k].(json.Number); ok {
		if f, err := n.Float64(); err == nil {
			return &f
		}
	}
	return nil
}

func intKw(m map[string]any, k string) *int {
	if f := numKw(m, k); f != nil {
		i := int(*f)
		return &i
	}
	return nil
}

// ---- 校验 ----

func (n *rule) check(path string, v any, out *[]Issue) {
	add := func(p, format string, args ...any) {
		if len(*out) < maxIssues {
			*out = append(*out, Issue{Path: pathOrRoot(p), Message: fmt.Sprintf(format, args...)})
		}
	}

	if len(n.types) > 0 && !typeMatches(n.types, v) {
		add(path, "expected %s, got %s", strings.Join(n.types, " or "), jsonType(v))
		return
	}
	if len(n.enum) > 0 && !inEnum(n.enum, v) {
		add(path, "must be one of %s", enumString(n.enum))
	}

	switch x := v.(type) {
	case string:
		l := utf8.RuneCountInString(x)
		if n.minLength != nil && l < *n.minLength {
			add(path, "length must be >= %d", *n.minLength)
		}
		if n.maxLength != nil && l > *n.maxLength {
			add(path, "length must be <= %d", *n.maxLength)
		}
		if n.pattern != nil && !n.pattern.MatchString(x) {
			add(path, "must match pattern %s", n.pattern)
		}
	case json.Number:
		f, _ := x.Float64()
		if n.minimum != nil && f < *n.minimum {
			add(path, "must be >= %v", *n.minimum)
		}
		if n.maximum != nil && f > *n.maximum {
			add(path, "must be <= %v", *n.maximum)
		}
	case []any:
		if n.minItems != nil && len(x) < *n.minItems {
			add(path, "must have at least %d items", *n.minItems)
		}
		if n.maxItems != nil && len(x) > *n.maxItems {
			add(path, "must have at most %d items", *n.maxItems)
		}
		if n.items != nil {
			for i, el := range x {
				n.items.check(path+"/"+strconv.Itoa(i), el, out)
			}
		}
	case map[string]any:
		for _, r := range n.required {
			if _, ok := x[r]; !ok {
				add(path, "missing required property %q", r)
			}
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			p := path + "/" + escape(k)
			if sub, ok := n.properties[k]; ok {
				sub.check(p, x[k], out)
				continue
			}
			switch {
			case n.noAdditional:
				add(p, "unexpected property")
			case n.additional != nil:
				n.additional.check(p, x[k], out)
			}
		}
	}
}

func jsonType(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case string:
		return "string"
	case json.Number:
		if isInteger(x) {
			return "integer"
		}
		return "number"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	}
	return fmt.Sprintf("%T", v)
}

func typeMatches(types []string, v any) bool {
	actual := jsonType(v)
	for _, t := range types {
		if t == actual || (t == "number" && actual == "integer") {
			return true
		}
	}
	return false
}

func isInteger(n json.Number) bool {
	if _, err := n.Int64(); err == nil {
		return true
	}
	f, err := n.Float64()
	return err == nil && !math.IsInf(f, 0) && f == math.Trunc(f)
}

func inEnum(enum []any, v any) bool {
	for _, e := range enum {
		if equalJSON(e, v) {
			return true
		}
	}
	return false
}

func equalJSON(a, b any) bool {
	switch x := a.(type) {
	case json.Number:
		y, ok := b.(json.Number)
		if !ok {
			return false
		}
		fx, _ := x.Float64()
		fy, _ := y.Float64()
		return fx == fy
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !equalJSON(x[i], y[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, xv := range x {
			yv, ok := y[k]
			if !ok || !equalJSON(xv, yv) {
				return false
			}
		}
		return true
	default:
		return a == b
	}
}

func enumString(enum []any) string {
	b, _ := json.Marshal(enum)
	return string(b)
}

func escape(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "~", "~0"), "/", "~1")
}

func pathOrRoot(p string) string {
	if p == "" {
		return "/"
	}
	return p
}
