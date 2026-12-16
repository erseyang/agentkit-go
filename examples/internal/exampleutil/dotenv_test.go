package exampleutil

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseDotEnvLine(t *testing.T) {
	cases := []struct {
		line, key, val string
		ok             bool
	}{
		{"", "", "", false},
		{"# comment", "", "", false},
		{"  # AGENTKIT_MODEL=x", "", "", false},
		{"AGENTKIT_MODEL=qwen-plus", "AGENTKIT_MODEL", "qwen-plus", true},
		{"export AGENTKIT_MODEL=qwen2.5:3b", "AGENTKIT_MODEL", "qwen2.5:3b", true},
		{`K="a b # c"`, "K", "a b # c", true},
		{`K='x y'`, "K", "x y", true},
		{"K=v # note", "K", "v", true},
		{"K=", "K", "", true},
		{"K=http://h/v1#frag", "K", "http://h/v1#frag", true},
		{"no equals", "", "", false},
	}
	for _, c := range cases {
		k, v, ok := parseDotEnvLine(c.line)
		if ok != c.ok || k != c.key || v != c.val {
			t.Errorf("parseDotEnvLine(%q) = (%q, %q, %v), want (%q, %q, %v)", c.line, k, v, ok, c.key, c.val, c.ok)
		}
	}
}

func TestLoadDotEnvKeepsExisting(t *testing.T) {
	p := filepath.Join(t.TempDir(), ".env")
	if err := os.WriteFile(p, []byte("EXUTIL_A=from_file\nEXUTIL_B=from_file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXUTIL_A", "from_shell")
	t.Setenv("EXUTIL_B", "") // 先注册清理，再取消设置
	os.Unsetenv("EXUTIL_B")

	if err := loadDotEnv(p); err != nil {
		t.Fatal(err)
	}
	if got := os.Getenv("EXUTIL_A"); got != "from_shell" {
		t.Errorf("EXUTIL_A = %q, want from_shell", got)
	}
	if got := os.Getenv("EXUTIL_B"); got != "from_file" {
		t.Errorf("EXUTIL_B = %q, want from_file", got)
	}
}
