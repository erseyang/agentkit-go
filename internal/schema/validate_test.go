package schema

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const orderSchema = `{
  "type": "object",
  "properties": {
    "id":     {"type": "string", "minLength": 3},
    "status": {"type": "string", "enum": ["draft", "paid"]},
    "qty":    {"type": "integer", "minimum": 1, "maximum": 99},
    "price":  {"type": "string", "pattern": "^\\d+(\\.\\d{1,2})?$"},
    "tags":   {"type": "array", "items": {"type": "string"}, "maxItems": 2},
    "note":   {"type": ["string", "null"]},
    "meta":   {"type": "object", "additionalProperties": {"type": "number"}},
    "any":    {}
  },
  "required": ["id", "status"],
  "additionalProperties": false
}`

func TestValidate(t *testing.T) {
	v := MustCompile(json.RawMessage(orderSchema))
	tests := []struct {
		name  string
		data  string
		wants []string // 期望错误中包含的片段；为空表示应通过
	}{
		{"valid minimal", `{"id":"A01","status":"paid"}`, nil},
		{"valid full", `{"id":"A01","status":"draft","qty":2,"price":"9.90","tags":["x"],"note":null,"meta":{"w":1.5},"any":[1,{"a":2}]}`, nil},
		{"integer written as 2.0", `{"id":"A01","status":"paid","qty":2.0}`, nil},
		{"missing required", `{"id":"A01"}`, []string{`/: missing required property "status"`}},
		{"enum", `{"id":"A01","status":"other"}`, []string{`/status: must be one of ["draft","paid"]`}},
		{"wrong type", `{"id":5,"status":"paid"}`, []string{"/id: expected string, got integer"}},
		{"float for integer", `{"id":"A01","status":"paid","qty":1.5}`, []string{"/qty: expected integer, got number"}},
		{"range", `{"id":"A01","status":"paid","qty":100}`, []string{"/qty: must be <= 99"}},
		{"pattern", `{"id":"A01","status":"paid","price":"9.999"}`, []string{"/price: must match pattern"}},
		{"min length counts runes", `{"id":"订单","status":"paid"}`, []string{"/id: length must be >= 3"}},
		{"array items and size", `{"id":"A01","status":"paid","tags":["a",1,"c"]}`, []string{"/tags: must have at most 2 items", "/tags/1: expected string"}},
		{"additional false", `{"id":"A01","status":"paid","extra":true}`, []string{"/extra: unexpected property"}},
		{"additional schema", `{"id":"A01","status":"paid","meta":{"w":"x"}}`, []string{"/meta/w: expected number, got string"}},
		{"multiple issues", `{"status":"x","qty":0}`, []string{"missing required property \"id\"", "/status: must be one of", "/qty: must be >= 1"}},
		{"not json", `{"id":`, []string{"not valid JSON"}},
		{"trailing data", `{"id":"A01","status":"paid"} {}`, []string{"not valid JSON"}},
		{"root type", `[]`, []string{"/: expected object, got array"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := v.Validate([]byte(tt.data))
			if len(tt.wants) == 0 {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("err = %v, want *ValidationError", err)
			}
			for _, w := range tt.wants {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not contain %q", err, w)
				}
			}
		})
	}
}

func TestCompileErrorsAndPermissive(t *testing.T) {
	if _, err := Compile(json.RawMessage(`{"type":"string","pattern":"("}`)); err == nil {
		t.Error("expected invalid pattern error")
	}
	if _, err := Compile(json.RawMessage(`{"properties":`)); err == nil {
		t.Error("expected invalid JSON error")
	}
	// 空 Schema 与未知关键字：接受任意值。
	for _, s := range []string{``, `{}`, `{"format":"email","anyOf":[{"type":"string"}]}`} {
		if err := MustCompile(json.RawMessage(s)).Validate([]byte(`123`)); err != nil {
			t.Errorf("schema %q: %v", s, err)
		}
	}
	if err := MustCompile(json.RawMessage(`{"const":"x"}`)).Validate([]byte(`"y"`)); err == nil {
		t.Error("const should reject")
	}
}

func TestStrictCompatible(t *testing.T) {
	type allRequired struct {
		A string   `json:"a"`
		B []string `json:"b"`
	}
	type withOptional struct {
		A string  `json:"a"`
		B *string `json:"b"`
	}
	type withMap struct {
		M map[string]int `json:"m"`
	}
	check := func(name string, raw json.RawMessage, want bool) {
		if got := StrictCompatible(raw); got != want {
			t.Errorf("%s: StrictCompatible = %v, want %v", name, got, want)
		}
	}
	r1, _ := For[allRequired]()
	r2, _ := For[withOptional]()
	r3, _ := For[withMap]()
	check("all required", r1, true)
	check("optional field", r2, false)
	check("map field", r3, false)
}

func TestOptionalEnumAcceptsNull(t *testing.T) {
	type in struct {
		Mode *string `json:"mode" enum:"fast,slow"`
	}
	raw, err := For[in]()
	if err != nil {
		t.Fatal(err)
	}
	v := MustCompile(raw)
	for _, ok := range []string{`{}`, `{"mode":null}`, `{"mode":"fast"}`} {
		if err := v.Validate([]byte(ok)); err != nil {
			t.Errorf("%s rejected: %v", ok, err)
		}
	}
	if err := v.Validate([]byte(`{"mode":"medium"}`)); err == nil {
		t.Error(`"medium" should be rejected`)
	}
}

// 推导出的 Schema 与校验器配合：结构体 Tag 约束能被校验出来。
func TestGeneratedSchemaRoundTrip(t *testing.T) {
	raw, err := For[order]()
	if err != nil {
		t.Fatal(err)
	}
	v := MustCompile(raw)
	ok := `{"id":"1","status":"paid","items":[{"sku":"S","price":"1.5"}],"note":null}`
	if err := v.Validate([]byte(ok)); err != nil {
		t.Fatalf("valid doc rejected: %v", err)
	}
	bad := `{"id":"1","status":"refunded","items":[{"sku":"S","price":"abc"}],"note":null}`
	err = v.Validate([]byte(bad))
	if err == nil || !strings.Contains(err.Error(), "/status") || !strings.Contains(err.Error(), "/items/0/price") {
		t.Fatalf("err = %v", err)
	}
}

func TestEnumNonStringValues(t *testing.T) {
	v := MustCompile(json.RawMessage(`{"enum":[1, 2.5, true, null, [1,"a"], {"k":{"n":1}}]}`))
	for _, ok := range []string{`1`, `1.0`, `2.5`, `true`, `null`, `[1,"a"]`, `{"k":{"n":1}}`} {
		if err := v.Validate([]byte(ok)); err != nil {
			t.Errorf("%s rejected: %v", ok, err)
		}
	}
	for _, bad := range []string{`3`, `false`, `"1"`, `[1]`, `[1,"b"]`, `{"k":{"n":2}}`, `{"k":{"n":1},"x":0}`} {
		if err := v.Validate([]byte(bad)); err == nil {
			t.Errorf("%s should be rejected", bad)
		}
	}
}
