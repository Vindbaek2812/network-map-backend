package config

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddress      string
	PollInterval     time.Duration
	UniFiURL         string
	UniFiUsername    string
	UniFiPassword    string
	UniFiSite        string
	HAURL            string
	HAToken          string
	HARefresh        time.Duration
	UniFiInsecureTLS bool
	CORSOrigins      []string
}

func Load() (Config, error) {
	if err := loadEnvFile(".env"); err != nil {
		return Config{}, fmt.Errorf("load .env: %w", err)
	}
	insecureTLS, err := strconv.ParseBool(env("UNIFI_INSECURE_TLS", "false"))
	if err != nil {
		return Config{}, fmt.Errorf("UNIFI_INSECURE_TLS must be true or false")
	}
	return Config{
		HTTPAddress:      env("HTTP_ADDRESS", ":8080"),
		PollInterval:     durationEnv("POLL_INTERVAL", 30*time.Second),
		UniFiURL:         strings.TrimRight(os.Getenv("UNIFI_URL"), "/"),
		UniFiUsername:    os.Getenv("UNIFI_USERNAME"),
		UniFiPassword:    os.Getenv("UNIFI_PASSWORD"),
		UniFiSite:        env("UNIFI_SITE", "default"),
		HAURL:            strings.TrimRight(os.Getenv("HA_URL"), "/"),
		HAToken:          os.Getenv("HA_TOKEN"),
		HARefresh:        durationEnv("HA_REFRESH_INTERVAL", 5*time.Minute),
		UniFiInsecureTLS: insecureTLS,
		CORSOrigins:      splitCSV(env("CORS_ALLOWED_ORIGINS", "*")),
	}, nil
}

func loadEnvFile(path string) error {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), 1024*1024)
	lineNumber := 0
	for scanner.Scan() {
		lineNumber++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		key, rawValue, found := strings.Cut(line, "=")
		key = strings.TrimSpace(key)
		if !found || key == "" || strings.ContainsAny(key, " \t\r\n") {
			return fmt.Errorf("%s:%d: expected KEY=value", path, lineNumber)
		}
		value, err := parseEnvValue(strings.TrimSpace(rawValue))
		if err != nil {
			return fmt.Errorf("%s:%d: invalid value for %s", path, lineNumber, key)
		}
		if _, exists := os.LookupEnv(key); exists {
			continue
		}
		if err := os.Setenv(key, value); err != nil {
			return fmt.Errorf("%s:%d: set %s: %w", path, lineNumber, key, err)
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	return nil
}

func parseEnvValue(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if raw[0] == '"' {
		end := strings.LastIndex(raw, `"`)
		if end == 0 {
			return "", fmt.Errorf("unterminated quoted value")
		}
		if suffix := strings.TrimSpace(raw[end+1:]); suffix != "" && !strings.HasPrefix(suffix, "#") {
			return "", fmt.Errorf("unexpected text after quoted value")
		}
		return strconv.Unquote(raw[:end+1])
	}
	if raw[0] == '\'' {
		end := strings.LastIndex(raw, "'")
		if end == 0 {
			return "", fmt.Errorf("unterminated quoted value")
		}
		if suffix := strings.TrimSpace(raw[end+1:]); suffix != "" && !strings.HasPrefix(suffix, "#") {
			return "", fmt.Errorf("unexpected text after quoted value")
		}
		return raw[1:end], nil
	}
	if comment := strings.Index(raw, " #"); comment >= 0 {
		raw = raw[:comment]
	}
	return strings.TrimSpace(raw), nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func durationEnv(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}
