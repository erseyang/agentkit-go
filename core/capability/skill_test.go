package capability

import (
	"context"
	"errors"
	"testing"
	"testing/fstest"
)

func TestParseSkill(t *testing.T) {
	s, err := ParseSkill([]byte("\ufeff---\r\nname: refund_policy\r\nversion: \"1.2.0\"\r\n# 注释\r\ndescription: 退款口径\r\n---\r\n\r\n# 流程\r\n1. 核对订单\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	if s.Name != "refund_policy" || s.Version != "1.2.0" || s.Description != "退款口径" || s.Body != "# 流程\n1. 核对订单" {
		t.Fatalf("%+v", s)
	}
	for _, bad := range []string{
		"name: x",
		"---\nname: x\nversion: 1\ndescription: d\n",
		"---\nname: Bad Name\nversion: 1\ndescription: d\n---\n",
		"---\nname: x\ndescription: d\n---\n",
		"---\nname: x\nversion: 1\n---\n",
		"---\nnot a header\n---\n",
	} {
		if _, err := ParseSkill([]byte(bad)); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestFSSkillProvider(t *testing.T) {
	ctx := context.Background()
	fsys := fstest.MapFS{
		"skills/refund/SKILL.md": {Data: []byte("---\nname: refund\nversion: 2\ndescription: 退款\n---\n退款正文")},
		"skills/audit.md":        {Data: []byte("---\nname: audit\nversion: 1\ndescription: 审计\n---\n审计正文")},
		"skills/notes.txt":       {Data: []byte("ignored")},
		"skills/empty/README":    {Data: []byte("ignored")},
	}
	p, err := NewFSSkillProvider(fsys, "skills")
	if err != nil {
		t.Fatal(err)
	}
	cat, _ := p.Catalog(ctx)
	if len(cat) != 2 || cat[0].Name != "audit" || cat[1].Name != "refund" {
		t.Fatalf("catalog = %+v", cat)
	}
	if s, err := p.Load(ctx, "refund", "2"); err != nil || s.Body != "退款正文" {
		t.Fatalf("%+v %v", s, err)
	}
	if _, err := p.Load(ctx, "refund", "1"); !errors.Is(err, ErrSkillNotFound) {
		t.Fatal(err)
	}

	fsys["skills/dup.md"] = &fstest.MapFile{Data: []byte("---\nname: audit\nversion: 9\ndescription: d\n---\n")}
	if _, err := NewFSSkillProvider(fsys, "skills"); err == nil {
		t.Fatal("duplicate name must fail")
	}
}

func TestMemorySkillProviderVersions(t *testing.T) {
	ctx := context.Background()
	p, err := NewMemorySkillProvider(Skill{Name: "sop", Version: "1", Description: "d", Body: "v1"})
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Publish(Skill{Name: "sop", Version: "2", Description: "d", Body: "v2"})
	cat, _ := p.Catalog(ctx)
	if len(cat) != 1 || cat[0].Version != "2" {
		t.Fatalf("catalog = %+v", cat)
	}
	// 旧版本仍可读取（进行中的运行锁定的是旧版本）。
	if s, _ := p.Load(ctx, "sop", "1"); s.Body != "v1" {
		t.Fatalf("old version = %+v", s)
	}
	if s, _ := p.Load(ctx, "sop", ""); s.Body != "v2" {
		t.Fatalf("current = %+v", s)
	}
	p.Withdraw("sop")
	if cat, _ := p.Catalog(ctx); len(cat) != 0 {
		t.Fatal("withdrawn skill must leave the catalog")
	}
	if _, err := p.Load(ctx, "sop", "2"); err != nil {
		t.Fatal("published versions stay loadable")
	}
	if err := p.Publish(Skill{Name: "x"}); err == nil {
		t.Fatal("invalid skill must be rejected")
	}
}
