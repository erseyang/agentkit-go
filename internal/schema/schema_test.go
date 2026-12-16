package schema

import (
	"encoding/json"
	"reflect"
	"testing"
)

type decimal struct{ v string }

func (decimal) JSONSchema() map[string]any {
	return map[string]any{"type": "string", "pattern": `^-?\d+(\.\d+)?$`}
}

type item struct {
	SKU   string  `json:"sku" desc:"商品编码"`
	Price decimal `json:"price"`
}

type order struct {
	ID     string   `json:"id"`
	Status string   `json:"status" enum:"draft,paid"`
	Items  []item   `json:"items"`
	Note   *string  `json:"note"`
	Tags   []string `json:"tags,omitempty"`
	Skip   string   `json:"-"`
	hidden string
}

func TestFor(t *testing.T) {
	raw, err := For[order]()
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	props := got["properties"].(map[string]any)
	if _, ok := props["Skip"]; ok {
		t.Error("json:\"-\" field should be skipped")
	}
	if _, ok := props["hidden"]; ok {
		t.Error("unexported field should be skipped")
	}
	req := got["required"].([]any)
	wantReq := []any{"id", "status", "items"}
	if !reflect.DeepEqual(req, wantReq) {
		t.Errorf("required = %v, want %v", req, wantReq)
	}
	status := props["status"].(map[string]any)
	if !reflect.DeepEqual(status["enum"], []any{"draft", "paid"}) {
		t.Errorf("enum = %v", status["enum"])
	}
	items := props["items"].(map[string]any)["items"].(map[string]any)
	itemProps := items["properties"].(map[string]any)
	if itemProps["sku"].(map[string]any)["description"] != "商品编码" {
		t.Errorf("desc tag not applied: %v", itemProps["sku"])
	}
	if itemProps["price"].(map[string]any)["pattern"] == nil {
		t.Errorf("JSONSchemaer not used: %v", itemProps["price"])
	}
}

type ptrSchemaer struct{}

func (*ptrSchemaer) JSONSchema() map[string]any {
	return map[string]any{"type": "string", "format": "ptr"}
}

type withPointers struct {
	Value  *decimal     `json:"value"`  // 值接收者，字段为指针（曾在 nil 指针上调用而 panic）
	ByPtr  ptrSchemaer  `json:"by_ptr"` // 指针接收者，字段为值
	ByPtr2 *ptrSchemaer `json:"by_ptr2"`
}

func TestSchemaerThroughPointers(t *testing.T) {
	m, err := FromType(reflect.TypeOf(withPointers{}))
	if err != nil {
		t.Fatal(err)
	}
	props := m["properties"].(map[string]any)
	if props["value"].(map[string]any)["pattern"] == nil {
		t.Errorf("value: %v", props["value"])
	}
	for _, k := range []string{"by_ptr", "by_ptr2"} {
		if props[k].(map[string]any)["format"] != "ptr" {
			t.Errorf("%s: %v", k, props[k])
		}
	}
}

type node struct {
	Next *node `json:"next"`
}

func TestRecursiveTypeErrors(t *testing.T) {
	if _, err := For[node](); err == nil {
		t.Fatal("expected error for recursive type")
	}
}
