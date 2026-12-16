// Package schema 通过反射从 Go 类型推导 JSON Schema。
//
// 支持的 Tag：
//   - json:"name,omitempty"：字段名；带 omitempty 或为指针的字段视为可选；"-" 忽略
//   - desc:"..."：字段描述
//   - enum:"a,b,c"：字符串枚举
//
// 字段类型实现了 JSONSchema() map[string]any（即 capability.JSONSchemaer）时直接使用其结果。
package schema

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"time"
)

type schemaer interface {
	JSONSchema() map[string]any
}

var (
	schemaerType = reflect.TypeOf((*schemaer)(nil)).Elem()
	timeType     = reflect.TypeOf(time.Time{})
	rawType      = reflect.TypeOf(json.RawMessage(nil))
)

// nullable 让 Schema 额外接受 null。
func nullable(s map[string]any) map[string]any {
	switch t := s["type"].(type) {
	case string:
		s["type"] = []any{t, "null"}
	case []any:
		for _, x := range t {
			if x == "null" {
				return s
			}
		}
		s["type"] = append(t, "null")
	}
	return s
}

// For 推导 T 的 JSON Schema。
func For[T any]() (json.RawMessage, error) {
	return Of(reflect.TypeOf((*T)(nil)).Elem())
}

// Of 推导 t 的 JSON Schema。
func Of(t reflect.Type) (json.RawMessage, error) {
	m, err := FromType(t)
	if err != nil {
		return nil, err
	}
	return json.Marshal(m)
}

// FromType 推导 t 的 JSON Schema（map 形式）。
func FromType(t reflect.Type) (map[string]any, error) {
	return (&generator{visiting: map[reflect.Type]bool{}}).gen(t)
}

type generator struct {
	visiting map[reflect.Type]bool
}

func (g *generator) gen(t reflect.Type) (map[string]any, error) {
	// 指针先解引用（避免在 nil 指针上调用值接收者的 JSONSchema()），并允许 null：
	// Go 中 nil 指针与 JSON null 对应，模型对可选字段传 null 是合法的。
	if t.Kind() == reflect.Pointer {
		s, err := g.gen(t.Elem())
		if err != nil {
			return nil, err
		}
		return nullable(s), nil
	}
	// 自定义 Schema 做浅拷贝，避免后续加 description 时改到实现方共享的 map。
	if t.Implements(schemaerType) {
		return maps.Clone(reflect.Zero(t).Interface().(schemaer).JSONSchema()), nil
	}
	if reflect.PointerTo(t).Implements(schemaerType) {
		return maps.Clone(reflect.New(t).Interface().(schemaer).JSONSchema()), nil
	}
	switch t {
	case timeType:
		return map[string]any{"type": "string", "format": "date-time"}, nil
	case rawType:
		return map[string]any{}, nil
	}

	switch t.Kind() {
	case reflect.Bool:
		return map[string]any{"type": "boolean"}, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]any{"type": "integer"}, nil
	case reflect.Float32, reflect.Float64:
		return map[string]any{"type": "number"}, nil
	case reflect.String:
		return map[string]any{"type": "string"}, nil
	case reflect.Interface:
		return map[string]any{}, nil
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return map[string]any{"type": "string", "contentEncoding": "base64"}, nil
		}
		items, err := g.gen(t.Elem())
		if err != nil {
			return nil, err
		}
		return map[string]any{"type": "array", "items": items}, nil
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return nil, fmt.Errorf("schema: map key must be string, got %s", t.Key())
		}
		vals, err := g.gen(t.Elem())
		if err != nil {
			return nil, err
		}
		return map[string]any{"type": "object", "additionalProperties": vals}, nil
	case reflect.Struct:
		return g.genStruct(t)
	}
	return nil, fmt.Errorf("schema: unsupported type %s", t)
}

func (g *generator) genStruct(t reflect.Type) (map[string]any, error) {
	if g.visiting[t] {
		return nil, fmt.Errorf("schema: recursive type %s is not supported", t)
	}
	g.visiting[t] = true
	defer delete(g.visiting, t)

	props := map[string]any{}
	required := []string{}
	if err := g.collectFields(t, props, &required); err != nil {
		return nil, err
	}
	return map[string]any{
		"type":                 "object",
		"properties":           props,
		"required":             required,
		"additionalProperties": false,
	}, nil
}

func (g *generator) collectFields(t reflect.Type, props map[string]any, required *[]string) error {
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		// 匿名嵌入且无 json 名：展开字段。
		if f.Anonymous && name == "" {
			ft := f.Type
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				if err := g.collectFields(ft, props, required); err != nil {
					return err
				}
				continue
			}
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		s, err := g.gen(f.Type)
		if err != nil {
			return fmt.Errorf("field %s.%s: %w", t.Name(), f.Name, err)
		}
		if d := f.Tag.Get("desc"); d != "" {
			s["description"] = d
		}
		if e := f.Tag.Get("enum"); e != "" {
			var vals []any
			for _, v := range strings.Split(e, ",") {
				vals = append(vals, v)
			}
			if f.Type.Kind() == reflect.Pointer {
				vals = append(vals, nil) // 可选枚举字段允许 null
			}
			s["enum"] = vals
		}
		props[name] = s
		optional := f.Type.Kind() == reflect.Pointer || strings.Contains(opts, "omitempty")
		if !optional {
			*required = append(*required, name)
		}
	}
	return nil
}
