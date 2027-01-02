package harness

import (
	"strings"
	"testing"
)

func TestRedactSensitiveDataRemovesPATsAndAuthorizationHeaders(t *testing.T) {
	pat := "ghp_" + strings.Repeat("a", 36)
	modernPAT := "github_pat_" + strings.Repeat("b_", 18)
	apiKey := "sk-" + strings.Repeat("c", 28)
	input := `{"Authorization":"Bearer ` + pat + `","note":"` + modernPAT + `","token":"opaque-value","api_key":"` + apiKey + `"}`
	redacted := RedactSensitiveString(input)
	for _, forbidden := range []string{pat, modernPAT, apiKey, "Bearer " + pat, "opaque-value"} {
		if strings.Contains(redacted, forbidden) {
			t.Fatalf("sensitive value remained after redaction: %q in %q", forbidden, redacted)
		}
	}
	if !strings.Contains(redacted, "Bearer [REDACTED]") || !strings.Contains(redacted, `"token":"[REDACTED]"`) {
		t.Fatalf("expected header and credential field placeholders, got %s", redacted)
	}
}

func TestBuildAllowlistedEnvDoesNotInheritUnlistedOrCredentialValues(t *testing.T) {
	source := []string{
		"PATH=/usr/bin",
		"LANG=C",
		"HOME=/host/global-config",
		"UNLISTED=value",
	}
	environment, err := BuildAllowlistedEnv(source, []string{"PATH", "LANG"}, map[string]string{"PATH": "/custom/bin"})
	if err != nil {
		t.Fatalf("BuildAllowlistedEnv() error = %v", err)
	}
	if len(environment) != 2 || environment[0] != "LANG=C" || environment[1] != "PATH=/custom/bin" {
		t.Fatalf("unexpected child environment: %#v", environment)
	}

	if _, err := BuildAllowlistedEnv(source, []string{"WORKER_TOKEN"}, nil); err == nil {
		t.Fatal("sensitive environment names must be rejected even if allowlisted")
	}
	if _, err := BuildAllowlistedEnv([]string{"PATH=ghp_" + strings.Repeat("c", 36)}, []string{"PATH"}, nil); err == nil {
		t.Fatal("recognized PAT-shaped values must be rejected from the child environment")
	}
	if _, err := BuildAllowlistedEnv(source, []string{"PATH"}, map[string]string{"HOME": "/controlled/home"}); err == nil {
		t.Fatal("overrides outside the allowlist must be rejected")
	}
}
