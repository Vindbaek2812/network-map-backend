package config

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestLoadEnvFileParsesValuesAndPreservesEnvironment(t *testing.T) {
	suffix := strconv.Itoa(os.Getpid())
	fileKey := "CONFIG_LOADER_FILE_" + suffix
	overrideKey := "CONFIG_LOADER_OVERRIDE_" + suffix
	singleQuotedKey := "CONFIG_LOADER_SINGLE_QUOTED_" + suffix
	restoreEnv(t, fileKey)
	restoreEnv(t, singleQuotedKey)
	t.Setenv(overrideKey, "from-process")

	path := filepath.Join(t.TempDir(), ".env")
	contents := strings.Join([]string{
		"# comment",
		fileKey + `="quoted value" # inline comment`,
		overrideKey + "=from-file",
		singleQuotedKey + "='literal # value'",
	}, "\n")
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}

	if err := loadEnvFile(path); err != nil {
		t.Fatalf("load env file: %v", err)
	}
	if got := os.Getenv(fileKey); got != "quoted value" {
		t.Fatalf("expected file value to be parsed, got %q", got)
	}
	if got := os.Getenv(overrideKey); got != "from-process" {
		t.Fatalf("process environment should override file, got %q", got)
	}
	if got := os.Getenv(singleQuotedKey); got != "literal # value" {
		t.Fatalf("expected single-quoted value to preserve #, got %q", got)
	}
}

func TestLoadEnvFileIgnoresMissingFile(t *testing.T) {
	if err := loadEnvFile(filepath.Join(t.TempDir(), "missing.env")); err != nil {
		t.Fatalf("missing env file should be optional: %v", err)
	}
}

func TestLoadEnvFileRejectsMalformedLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	if err := os.WriteFile(path, []byte("not-an-assignment\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := loadEnvFile(path); err == nil {
		t.Fatal("expected malformed assignment to fail")
	}
}

func TestLoadReadsUniFiInsecureTLSFlag(t *testing.T) {
	t.Setenv("UNIFI_INSECURE_TLS", "true")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if !cfg.UniFiInsecureTLS {
		t.Fatal("expected UniFi insecure TLS flag to be enabled")
	}
}

func restoreEnv(t *testing.T, key string) {
	t.Helper()
	old, existed := os.LookupEnv(key)
	if err := os.Unsetenv(key); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if existed {
			_ = os.Setenv(key, old)
		} else {
			_ = os.Unsetenv(key)
		}
	})
}
