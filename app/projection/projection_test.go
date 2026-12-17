package projection

import (
	"strings"
	"testing"
)

func TestKeyRedactor(t *testing.T) {
	for in, want := range map[string]string{
		`{"user":"bob","Password":"x","nested":{"api_key":"k","ok":1},"list":[{"token":"t"}]}`: `{"list":[{"token":"***"}],"nested":{"api_key":"***","ok":1},"user":"bob","Password":"***"}`,
		`plain text password=1`: `plain text password=1`,
		`{broken`:               `{broken`,
		`{"amount":12.50}`:      `{"amount":12.50}`,
	} {
		got := DefaultRedactor.Redact("args", in)
		if strings.Contains(want, "***") {
			for _, secret := range []string{`"x"`, `"k"`, `"t"`} {
				if strings.Contains(got, secret) {
					t.Errorf("Redact(%s) leaked %s: %s", in, secret, got)
				}
			}
			continue
		}
		if got != want {
			t.Errorf("Redact(%s) = %s, want %s", in, got, want)
		}
	}
}
