package config

import (
	"strings"
	"testing"
	"time"
)

const stbGatewayYAML = `
server:
  addr: "127.0.0.1:8082"
  require_healthy_backend: true
  trusted_proxies: ["127.0.0.1/32", "::1/128"]
logging:
  level: info
  json: true
auth:
  enabled: true
  keys: ["${STB_GATEWAY_KEY:test-key}"]
  exempt_paths: [/healthz, /livez, /readyz, /metrics]
rate_limit:
  enabled: true
  rps: 10
  burst: 20
  keys: [ip, tenant, model]
breaker:
  enabled: true
  window: 30s
  failure_threshold: 3
  failure_rate: 0.5
  min_samples: 5
  cooldown: 15s
model_gateway:
  enabled: true
  slow_latency: 2500ms
  max_fen_length: 256
  maia_bots: [chesstatic-800, rohit]
  services:
    - name: chessasr
      base_url: http://127.0.0.1:8093
      health_path: /health
      health_check: on
      health_timeout: 2s
      timeout: 15s
      max_body_bytes: 2097152
      capacity: 1
      max_queue: 2
      queue_timeout: 3s
      rate_limit:
        rps: 2
        burst: 4
        keys: [ip]
    - name: maia
      base_url: http://127.0.0.1:8092
      health_path: /healthz
      timeout: 5s
      max_body_bytes: 8192
      capacity: 1
      max_queue: 2
      queue_timeout: 1s
    - name: stockfish
      base_url: http://127.0.0.1:8091
      health_path: /healthz
      timeout: 5s
      max_body_bytes: 8192
      capacity: 1
      max_queue: 2
      queue_timeout: 1s
`

func TestParseSTBGatewayConfig(t *testing.T) {
	cfg, err := Parse([]byte(stbGatewayYAML))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if len(cfg.Backends) != 0 {
		t.Fatalf("expected no text backends, got %d", len(cfg.Backends))
	}
	mg := cfg.ModelGateway
	if !mg.Enabled || mg.ChessASRBackend != "chessasr" || mg.MaiaBackend != "maia" || mg.StockfishBackend != "stockfish" {
		t.Fatalf("gateway defaults/refs wrong: %+v", mg)
	}
	if mg.SlowLatency != 2500*time.Millisecond || mg.MaxFenLength != 256 || len(mg.MaiaBots) != 2 {
		t.Fatalf("gateway settings wrong: %+v", mg)
	}
	asr := mg.Services[0]
	if asr.MaxBodyBytes != 2<<20 || asr.Capacity != 1 || asr.MaxQueue != 2 || asr.QueueTimeout != 3*time.Second || asr.Timeout != 15*time.Second {
		t.Fatalf("chessasr settings: %+v", asr)
	}
	if asr.RateLimit == nil || asr.RateLimit.RPS != 2 || asr.RateLimit.Burst != 4 {
		t.Fatalf("chessasr rate limit: %+v", asr.RateLimit)
	}
	maia := mg.Services[1]
	if maia.HealthCheck != "on" || maia.HealthTimeout != 2*time.Second || maia.MaxBodyBytes != 8192 || maia.Capacity != 1 || maia.Timeout != 5*time.Second {
		t.Fatalf("maia defaults: %+v", maia)
	}
}

func TestGatewayConfigDefaultsWithoutTextBackends(t *testing.T) {
	yaml := `
model_gateway:
  enabled: true
  services:
    - name: chessasr
      base_url: http://127.0.0.1:8093
      health_path: /health
    - name: maia
      base_url: http://127.0.0.1:8092
    - name: stockfish
      base_url: http://127.0.0.1:8091
`
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	mg := cfg.ModelGateway
	if mg.SlowLatency != 2500*time.Millisecond || mg.MaxFenLength != 256 || mg.ChessASRBackend == "" {
		t.Fatalf("gateway defaults: %+v", mg)
	}
	if mg.Services[0].MaxBodyBytes != 2<<20 {
		t.Fatalf("chessasr default body cap = %d", mg.Services[0].MaxBodyBytes)
	}
	if mg.Services[1].MaxBodyBytes != 8192 || mg.Services[2].MaxBodyBytes != 8192 {
		t.Fatalf("model default body cap: %d %d", mg.Services[1].MaxBodyBytes, mg.Services[2].MaxBodyBytes)
	}
	for _, svc := range mg.Services {
		if svc.Capacity != 1 || svc.Timeout != 10*time.Second || svc.HealthTimeout != 2*time.Second || svc.HealthCheck != "on" {
			t.Fatalf("service defaults: %+v", svc)
		}
	}
	if mg.Services[1].HealthPath != "/healthz" {
		t.Fatalf("health path default: %q", mg.Services[1].HealthPath)
	}
}

func TestGatewayConfigValidation(t *testing.T) {
	cases := map[string]string{
		"no backends":            `logging: {level: error}`,
		"enabled no services":    "model_gateway:\n  enabled: true\n",
		"unknown route ref":      "model_gateway:\n  enabled: true\n  services:\n    - name: chessasr\n      base_url: http://127.0.0.1:8093\n",
		"duplicate service":      "model_gateway:\n  enabled: true\n  services:\n    - name: chessasr\n      base_url: http://127.0.0.1:8093\n    - name: chessasr\n      base_url: http://127.0.0.1:8092\n",
		"bad base_url":           "model_gateway:\n  enabled: true\n  services:\n    - name: chessasr\n      base_url: ftp://127.0.0.1:8093\n",
		"bad health check":       "model_gateway:\n  enabled: true\n  services:\n    - name: chessasr\n      base_url: http://127.0.0.1:8093\n      health_check: maybe\n",
		"negative capacity":      "model_gateway:\n  enabled: true\n  services:\n    - name: chessasr\n      base_url: http://127.0.0.1:8093\n      capacity: -1\n",
		"negative queue":         "model_gateway:\n  enabled: true\n  services:\n    - name: chessasr\n      base_url: http://127.0.0.1:8093\n      max_queue: -1\n",
		"invalid trusted proxy":  "server:\n  trusted_proxies: [not-a-cidr]\nbackends:\n  - name: b\n    base_url: http://127.0.0.1:8000\n    protocol: openai\n",
		"invalid max fen length": "model_gateway:\n  enabled: true\n  max_fen_length: 99999\n  services:\n    - name: chessasr\n      base_url: http://127.0.0.1:8093\n",
		"empty maia bots list":   "model_gateway:\n  enabled: true\n  maia_bots: []\n  services:\n    - name: chessasr\n      base_url: http://127.0.0.1:8093\n",
	}
	for name, yaml := range cases {
		if _, err := Parse([]byte(yaml)); err == nil {
			t.Errorf("%s: expected validation error", name)
		}
	}
	// Check a useful error fragment for one case.
	_, err := Parse([]byte(cases["bad base_url"]))
	if err == nil || !strings.Contains(err.Error(), "invalid base_url") {
		t.Fatalf("bad base_url error = %v", err)
	}
}
