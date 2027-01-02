package harness

import (
	"regexp"
	"sort"
	"strings"
)

var (
	authorizationValuePattern   = regexp.MustCompile(`(?i)(authorization\s*["']?\s*[:=]\s*["']?)(?:(bearer|basic)\s+)?([^"' \t\r\n,}]+)`)
	credentialAssignmentPattern = regexp.MustCompile(`(?i)((?:token|secret|password|access[_-]?token|api[_-]?key|personal[_-]?access[_-]?token)\s*["']?\s*[:=]\s*["']?)([^"' \t\r\n,}\]]+)`)
	knownPATPatterns            = []*regexp.Regexp{
		regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9]{20,}\b`),
		regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{20,}\b`),
		regexp.MustCompile(`\bglpat-[A-Za-z0-9_-]{20,}\b`),
		regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9-]{10,}\b`),
		regexp.MustCompile(`(?i)\bpat_[A-Za-z0-9_-]{20,}\b`),
		regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{20,}\b`),
	}
	sensitiveEnvironmentNamePattern = regexp.MustCompile(`(?i)(token|secret|password|credential|api[_-]?key|authorization|(^|[_-])pat($|[_-]))`)
	environmentNamePattern          = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// RedactSensitiveData replaces known PAT shapes, authorization values, and
// common credential assignments before data is written to local logs.
func RedactSensitiveData(data []byte) []byte {
	redacted := authorizationValuePattern.ReplaceAllStringFunc(string(data), func(match string) string {
		parts := authorizationValuePattern.FindStringSubmatch(match)
		if len(parts) != 4 {
			return "[REDACTED]"
		}
		if parts[2] == "" {
			return parts[1] + "[REDACTED]"
		}
		return parts[1] + parts[2] + " [REDACTED]"
	})
	redacted = credentialAssignmentPattern.ReplaceAllString(redacted, `${1}[REDACTED]`)
	for _, pattern := range knownPATPatterns {
		redacted = pattern.ReplaceAllString(redacted, "[REDACTED]")
	}
	return []byte(redacted)
}

// RedactSensitiveString is the string equivalent of RedactSensitiveData.
func RedactSensitiveString(value string) string {
	return string(RedactSensitiveData([]byte(value)))
}

// BuildAllowlistedEnv constructs a child environment from an explicit allowlist.
// It never reads os.Environ, rejects sensitive variable names and rejects
// allowlisted values containing a recognized credential shape.
func BuildAllowlistedEnv(source []string, allowlist []string, overrides map[string]string) ([]string, error) {
	allowed := make(map[string]struct{}, len(allowlist))
	for _, name := range allowlist {
		if !environmentNamePattern.MatchString(name) {
			return nil, errInvalidEnvironmentName(name)
		}
		if sensitiveEnvironmentNamePattern.MatchString(name) {
			return nil, errSensitiveEnvironmentName(name)
		}
		allowed[name] = struct{}{}
	}

	values := make(map[string]string, len(allowed)+len(overrides))
	for _, entry := range source {
		name, value, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if _, ok := allowed[name]; !ok {
			continue
		}
		if containsRecognizedCredential(value) {
			return nil, errCredentialEnvironmentValue(name)
		}
		values[name] = value
	}
	for name, value := range overrides {
		if !environmentNamePattern.MatchString(name) {
			return nil, errInvalidEnvironmentName(name)
		}
		if sensitiveEnvironmentNamePattern.MatchString(name) {
			return nil, errSensitiveEnvironmentName(name)
		}
		if _, ok := allowed[name]; !ok {
			return nil, errEnvironmentNameNotAllowlisted(name)
		}
		if containsRecognizedCredential(value) {
			return nil, errCredentialEnvironmentValue(name)
		}
		values[name] = value
	}

	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	// Keep process environments deterministic for tests and reproducible launches.
	sort.Strings(names)
	environment := make([]string, 0, len(names))
	for _, name := range names {
		environment = append(environment, name+"="+values[name])
	}
	return environment, nil
}

func containsRecognizedCredential(value string) bool {
	return RedactSensitiveString(value) != value
}

type environmentError string

func (e environmentError) Error() string { return string(e) }

func errInvalidEnvironmentName(name string) error {
	return environmentError("invalid child environment name " + name)
}

func errSensitiveEnvironmentName(name string) error {
	return environmentError("sensitive child environment name is forbidden: " + name)
}

func errEnvironmentNameNotAllowlisted(name string) error {
	return environmentError("child environment override is not allowlisted: " + name)
}

func errCredentialEnvironmentValue(name string) error {
	return environmentError("recognized credential value is forbidden for child environment name " + name)
}
