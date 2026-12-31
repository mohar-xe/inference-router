package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

const validYAML = `
server:
  addr: ":9090"
logging:
  level: debug
backends:
  - name: primary
    base_url: https://api.openai.com
    protocol: openai
    api_version: v1
    weight: 3
  - name: anthropic-up
    base_url: https://api.anthropic.com
    protocol: anthropic
    api_version: "2023-06-01"
routes:
  - name: fast
    models: [gpt-4, claude-3]
    strategy: latency
    backends: [primary, anthropic-up]
`

func TestParseValid(t *testing.T) {
	cfg, err := Parse([]byte(validYAML))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Server.Addr != ":9090" {
		t.Fatalf("addr = %q", cfg.Server.Addr)
	}
	if cfg.Server.ShutdownTimeout <= 0 {
		t.Fatal("default ShutdownTimeout not applied")
	}
	if cfg.Retry.MaxAttempts != 3 {
		t.Fatalf("default retry attempts = %d", cfg.Retry.MaxAttempts)
	}
	if len(cfg.Backends) != 2 {
		t.Fatalf("backends = %d", len(cfg.Backends))
	}
	if cfg.Backends[0].Weight != 3 {
		t.Fatalf("weight = %d", cfg.Backends[0].Weight)
	}
	if len(cfg.Routes) != 1 {
		t.Fatalf("routes = %d", len(cfg.Routes))
	}
	if cfg.Routes[0].Strategy != StrategyLatency {
		t.Fatalf("strategy = %q", cfg.Routes[0].Strategy)
	}
}

// TestCacheMatchBodyDefaultsTrue verifies the documented default: omitting
// match_body includes the request body in the cache key, while an explicit
// false is preserved.
func TestCacheMatchBodyDefaultsTrue(t *testing.T) {
	yaml := `
backends:
  - name: primary
    base_url: https://api.openai.com
routes:
  - name: default
    backends: [primary]
    cache:
      ttl: 30s
`
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Routes[0].Cache.MatchBody == nil || !*cfg.Routes[0].Cache.MatchBody {
		t.Fatal("match_body must default to true")
	}
	if cfg.Routes[0].Cache.TTL != 30*time.Second {
		t.Fatalf("route cache ttl = %v", cfg.Routes[0].Cache.TTL)
	}

	yamlFalse := `
backends:
  - name: primary
    base_url: https://api.openai.com
routes:
  - name: default
    backends: [primary]
    cache:
      match_body: false
`
	cfg2, err := Parse([]byte(yamlFalse))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg2.Routes[0].Cache.MatchBody == nil || *cfg2.Routes[0].Cache.MatchBody {
		t.Fatal("explicit match_body: false must be preserved")
	}
}

func TestEnvSubstitution(t *testing.T) {
	os.Setenv("ROUTER_TEST_KEY", "sk-test-123")
	defer os.Unsetenv("ROUTER_TEST_KEY")
	// Splice an env-keyed backend into the backends list (before routes:).
	idx := strings.Index(validYAML, "routes:")
	yaml := validYAML[:idx] + `
  - name: env-backend
    base_url: https://example.com
    protocol: openai
    api_key: ${ROUTER_TEST_KEY}
` + validYAML[idx:]
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	var key string
	for _, b := range cfg.Backends {
		if b.Name == "env-backend" {
			key = b.APIKey
		}
	}
	if key != "sk-test-123" {
		t.Fatalf("env substitution failed: got %q", key)
	}
}

func TestEnvSubstitutionDefault(t *testing.T) {
	yaml := `backends:
  - name: b
    base_url: https://example.com
    protocol: openai
    api_key: ${MISSING_VAR_XYZ:fallback-key}
`
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Backends[0].APIKey != "fallback-key" {
		t.Fatalf("default not applied: %q", cfg.Backends[0].APIKey)
	}
}

func TestEnvSubstitutionMissing(t *testing.T) {
	yaml := `backends:
  - name: b
    base_url: https://example.com
    protocol: openai
    api_key: ${DEFINITELY_NOT_SET_ANYWHERE}
`
	if _, err := Parse([]byte(yaml)); err == nil {
		t.Fatal("expected error for missing env var without default")
	}
}

func TestValidationErrors(t *testing.T) {
	bad := `backends:
  - name: b
    base_url: "not a url"
    protocol: weird
routes:
  - name: r
    backends: [missing-backend]
`
	_, err := Parse([]byte(bad))
	if err == nil {
		t.Fatal("expected validation errors")
	}
	msg := err.Error()
	if !strings.Contains(msg, "invalid base_url") ||
		!strings.Contains(msg, "protocol must be") ||
		!strings.Contains(msg, "unknown backend") {
		t.Fatalf("unexpected error: %v", msg)
	}
}

func TestHealthCheckConfig(t *testing.T) {
	yaml := `
backends:
  - name: local
    base_url: http://localhost:8000
    health_check: off
  - name: defaulted
    base_url: http://localhost:8001
routes:
  - name: r
    backends: [local, defaulted]
`
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Backends[0].HealthCheck != "off" {
		t.Fatalf("health_check = %q, want off", cfg.Backends[0].HealthCheck)
	}
	if cfg.Backends[1].HealthCheck != "on" || cfg.Backends[1].HealthPath != "/healthz" {
		t.Fatalf("defaults not applied: check=%q path=%q", cfg.Backends[1].HealthCheck, cfg.Backends[1].HealthPath)
	}
	if cfg.Backends[0].HealthTimeout != 5*time.Second {
		t.Fatalf("health_timeout default = %v", cfg.Backends[0].HealthTimeout)
	}

	bad := `
backends:
  - name: local
    base_url: http://localhost:8000
    health_check: maybe
    health_timeout: -1s
routes:
  - name: r
    backends: [local]
`
	if _, err := Parse([]byte(bad)); err == nil {
		t.Fatal("expected validation error for invalid health_check / health_timeout")
	}
}

func TestWatchDetectsChange(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/config.yaml"
	write := func(s string) {
		if err := os.WriteFile(path, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(validYAML)

	reloaded := make(chan *Config, 1)
	stop := Watch(path, 10*time.Millisecond, func(c *Config) {
		select {
		case reloaded <- c:
		default:
		}
	}, func(err error) {
		t.Logf("watch error: %v", err)
	})
	defer stop()

	// Change the file; the watcher should fire with the new config.
	write(strings.Replace(validYAML, ":9090", ":9191", 1))
	select {
	case c := <-reloaded:
		if c.Server.Addr != ":9191" {
			t.Fatalf("reload didn't pick up change: addr=%q", c.Server.Addr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("watcher did not fire after file change")
	}
}
