// Package config defines the inference router's configuration schema,
// provides YAML parsing with environment-variable substitution, validation,
// and defaults, plus a hot-reload watcher.
package config

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the root configuration object.
type Config struct {
	Server       Server       `yaml:"server"`
	Logging      Logging      `yaml:"logging"`
	Auth         Auth         `yaml:"auth"`
	RateLimit    RateLimit    `yaml:"rate_limit"`
	Cache        Cache        `yaml:"cache"`
	Retry        Retry        `yaml:"retry"`
	Breaker      Breaker      `yaml:"breaker"`
	Backends     []Backend    `yaml:"backends"`
	Routes       []Route      `yaml:"routes"`
	ModelGateway ModelGateway `yaml:"model_gateway"`
}

// Server configures the HTTP listener.
type Server struct {
	Addr              string        `yaml:"addr"`
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	IdleTimeout       time.Duration `yaml:"idle_timeout"`
	MaxBodyBytes      int64         `yaml:"max_body_bytes"`
	// RequireHealthyBackend makes /readyz return 503 when every backend is
	// unhealthy (or disabled). Off by default so single-backend setups without
	// health checks stay ready.
	RequireHealthyBackend bool `yaml:"require_healthy_backend"`
	// TrustedProxies lists CIDRs whose forwarding headers (CF-Connecting-IP,
	// X-Forwarded-For) may be trusted for client identity. Empty means never
	// trust client-supplied forwarding headers.
	TrustedProxies []string `yaml:"trusted_proxies"`
}

// Logging configures structured log output.
type Logging struct {
	Level string `yaml:"level"` // debug | info | warn | error
	JSON  bool   `yaml:"json"`  // emit JSON lines
}

// Auth configures static bearer-token API keys.
type Auth struct {
	Enabled     bool     `yaml:"enabled"`
	Keys        []string `yaml:"keys"`
	ExemptPaths []string `yaml:"exempt_paths"`
}

// RateLimit configures the global (default) rate limiting applied to
// requests that do not match a route-specific rule.
type RateLimit struct {
	Enabled bool     `yaml:"enabled"`
	RPS     float64  `yaml:"rps"`
	Burst   int      `yaml:"burst"`
	Keys    []string `yaml:"keys"` // ip, tenant, model, key — dimensions to limit on
}

// Cache configures the response cache.
type Cache struct {
	Enabled       bool          `yaml:"enabled"`
	DefaultTTL    time.Duration `yaml:"default_ttl"`
	MaxSize       int           `yaml:"max_size"`        // max cached entries
	MaxEntryBytes int64         `yaml:"max_entry_bytes"` // skip caching bodies larger than this
}

// Retry configures request retry behaviour across backends.
type Retry struct {
	MaxAttempts     int           `yaml:"max_attempts"`
	BackoffBase     time.Duration `yaml:"backoff_base"` // exponential base
	MaxBackoff      time.Duration `yaml:"max_backoff"`
	RetryOnTimeout  bool          `yaml:"retry_on_timeout"`
	RetryStatuses   []int         `yaml:"retry_statuses"`   // extra statuses (429/5xx always retried)
	BackendCooldown time.Duration `yaml:"backend_cooldown"` // pause a backend after an attempt fails
}

// Breaker configures the per-backend circuit breaker.
type Breaker struct {
	Enabled          bool          `yaml:"enabled"`
	Window           time.Duration `yaml:"window"`            // sliding window over samples
	FailureThreshold int           `yaml:"failure_threshold"` // min failures to consider tripping
	FailureRate      float64       `yaml:"failure_rate"`      // failure ratio required to trip
	MinSamples       int           `yaml:"min_samples"`       // min samples before tripping
	Cooldown         time.Duration `yaml:"cooldown"`          // time in open before half-open
	HalfOpenMax      int           `yaml:"half_open_max"`     // concurrent probes allowed in half-open
	SuccessThreshold int           `yaml:"success_threshold"` // consecutive successes to close
	SlowLatency      time.Duration `yaml:"slow_latency"`      // reject backend if EWMA latency exceeds this
}

// Protocol identifies the upstream wire format.
type Protocol string

const (
	ProtocolOpenAI    Protocol = "openai"
	ProtocolAnthropic Protocol = "anthropic"
)

// ModelGateway configures the fixed, allowlisted chess model gateway routes
// (ChessASR, Maia, Stockfish) that run alongside the text LLM router.
type ModelGateway struct {
	Enabled          bool           `yaml:"enabled"`
	SlowLatency      time.Duration  `yaml:"slow_latency"`
	MaxFenLength     int            `yaml:"max_fen_length"`
	ChessASRBackend  string         `yaml:"chessasr_backend"`
	MaiaBackend      string         `yaml:"maia_backend"`
	StockfishBackend string         `yaml:"stockfish_backend"`
	MaiaBots         []string       `yaml:"maia_bots"`
	Services         []ModelBackend `yaml:"services"`
}

// ModelBackend is a plain HTTP chess model service with bounded concurrency
// and queueing.
type ModelBackend struct {
	Name          string            `yaml:"name"`
	BaseURL       string            `yaml:"base_url"`
	HealthPath    string            `yaml:"health_path"`
	HealthCheck   string            `yaml:"health_check"`
	HealthTimeout time.Duration     `yaml:"health_timeout"`
	Timeout       time.Duration     `yaml:"timeout"`
	MaxBodyBytes  int64             `yaml:"max_body_bytes"`
	Capacity      int               `yaml:"capacity"`
	MaxQueue      int               `yaml:"max_queue"`
	QueueTimeout  time.Duration     `yaml:"queue_timeout"`
	Headers       map[string]string `yaml:"headers"`
	RateLimit     *RateLimitRule    `yaml:"rate_limit"`
}

// Backend is a single upstream inference endpoint.
type Backend struct {
	Name        string            `yaml:"name"`
	BaseURL     string            `yaml:"base_url"`
	APIKey      string            `yaml:"api_key"`      // optional; otherwise the caller's key is forwarded
	APIVersion  string            `yaml:"api_version"`  // e.g. "v1"
	Protocol    Protocol          `yaml:"protocol"`     // openai | anthropic
	ModelPrefix string            `yaml:"model_prefix"` // prefix upstream model names with this (e.g. "claude-")
	ModelMap    []ModelMap        `yaml:"model_map"`    // local model -> upstream model rewrites
	Headers     map[string]string `yaml:"headers"`      // extra headers added to upstream requests
	Timeout     time.Duration     `yaml:"timeout"`
	Weight      int               `yaml:"weight"`
	Priority    int               `yaml:"priority"` // lower = preferred; only used by priority strategy
	Capacity    int               `yaml:"capacity"` // max concurrent in-flight; 0 = unlimited
	HealthPath  string            `yaml:"health_path"`
	// HealthCheck explicitly enables or disables periodic probing: on | off.
	// When off, health_path is ignored and the backend stays eligible.
	HealthCheck string `yaml:"health_check"`
	// HealthTimeout bounds each individual health probe (default 5s).
	HealthTimeout time.Duration `yaml:"health_timeout"`
	Disabled      bool          `yaml:"disabled"`
}

// ModelMap maps a requested model name to an upstream model name.
type ModelMap struct {
	From string `yaml:"from"`
	To   string `yaml:"to"`
}

// Route binds a set of models to a set of backends and policies.
type Route struct {
	Name         string         `yaml:"name"`
	Models       []string       `yaml:"models"`   // empty = catch-all
	Strategy     string         `yaml:"strategy"` // latency | weighted | priority
	Backends     []string       `yaml:"backends"`
	RateLimit    *RateLimitRule `yaml:"rate_limit"`
	Cache        *CacheRule     `yaml:"cache"`
	ModelRewrite *ModelRewrite  `yaml:"model_rewrite"`
}

// Strategy names.
const (
	StrategyLatency  = "latency"
	StrategyWeighted = "weighted"
	StrategyPriority = "priority"
)

// RateLimitRule is a route-scoped rate limit.
type RateLimitRule struct {
	RPS   float64  `yaml:"rps"`
	Burst int      `yaml:"burst"`
	Keys  []string `yaml:"keys"`
}

// CacheRule is a route-scoped cache override.
type CacheRule struct {
	TTL       time.Duration `yaml:"ttl"`
	MaxSize   int           `yaml:"max_size"`
	MatchBody *bool         `yaml:"match_body"` // include request body in the cache key (default true)
}

// ModelRewrite overrides the requested model before forwarding.
type ModelRewrite struct {
	Map []ModelMap `yaml:"map"`
}

// UnmarshalYAML normalises empty YAML maps so pointer fields work consistently.
func (r *Route) UnmarshalYAML(node *yaml.Node) error {
	type plain Route
	var p plain
	if err := node.Decode(&p); err != nil {
		return err
	}
	*r = Route(p)
	return nil
}

var envPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::([^}]*))?\}`)

// substituteEnv walks the parsed YAML document and replaces `${VAR}` and
// `${VAR:default}` placeholders in every scalar string using lookup.
func substituteEnv(n *yaml.Node, lookup func(string) (string, bool)) error {
	switch n.Kind {
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			if err := substituteEnv(n.Content[i+1], lookup); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		for _, c := range n.Content {
			if err := substituteEnv(c, lookup); err != nil {
				return err
			}
		}
	case yaml.ScalarNode:
		if !envPattern.MatchString(n.Value) {
			return nil
		}
		var err error
		out := envPattern.ReplaceAllStringFunc(n.Value, func(m string) string {
			sm := envPattern.FindStringSubmatch(m)
			if v, ok := lookup(sm[1]); ok {
				return v
			}
			if sm[2] == "" {
				// No value and no default: hard error.
				err = fmt.Errorf("env var %s not set and no default provided", sm[1])
				return m
			}
			return sm[2]
		})
		if err != nil {
			return err
		}
		n.Value = out
	}
	return nil
}

// Parse decodes YAML into a validated, defaulted Config. Placeholders of the
// form ${VAR} or ${VAR:default} are resolved from the process environment.
func Parse(raw []byte) (*Config, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("yaml: %w", err)
	}
	// Unmarshal into a yaml.Node yields a DocumentNode; substitute over its
	// single child (the root mapping/sequence).
	if len(doc.Content) > 0 {
		if err := substituteEnv(doc.Content[0], os.LookupEnv); err != nil {
			return nil, err
		}
	}
	var cfg Config
	if err := doc.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("yaml: %w", err)
	}
	cfg.applyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// LoadFile reads and parses the config file at path.
func LoadFile(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(raw)
}

func (c *Config) applyDefaults() {
	if c.Server.Addr == "" {
		c.Server.Addr = ":8080"
	}
	if c.Server.ShutdownTimeout == 0 {
		c.Server.ShutdownTimeout = 15 * time.Second
	}
	if c.Server.ReadHeaderTimeout == 0 {
		c.Server.ReadHeaderTimeout = 10 * time.Second
	}
	if c.Server.IdleTimeout == 0 {
		c.Server.IdleTimeout = 120 * time.Second
	}
	if c.Server.MaxBodyBytes == 0 {
		c.Server.MaxBodyBytes = 10 << 20
	}
	if c.Logging.Level == "" {
		c.Logging.Level = "info"
	}
	if c.Retry.MaxAttempts == 0 {
		c.Retry.MaxAttempts = 3
	}
	if c.Retry.BackoffBase == 0 {
		c.Retry.BackoffBase = 200 * time.Millisecond
	}
	if c.Retry.MaxBackoff == 0 {
		c.Retry.MaxBackoff = 10 * time.Second
	}
	if c.Retry.BackendCooldown == 0 {
		c.Retry.BackendCooldown = 500 * time.Millisecond
	}
	if c.Breaker.Window == 0 {
		c.Breaker.Window = 30 * time.Second
	}
	if c.Breaker.FailureThreshold == 0 {
		c.Breaker.FailureThreshold = 5
	}
	if c.Breaker.FailureRate == 0 {
		c.Breaker.FailureRate = 0.5
	}
	if c.Breaker.MinSamples == 0 {
		c.Breaker.MinSamples = 10
	}
	if c.Breaker.Cooldown == 0 {
		c.Breaker.Cooldown = 30 * time.Second
	}
	if c.Breaker.HalfOpenMax == 0 {
		c.Breaker.HalfOpenMax = 1
	}
	if c.Breaker.SuccessThreshold == 0 {
		c.Breaker.SuccessThreshold = 1
	}
	if c.Cache.DefaultTTL == 0 {
		c.Cache.DefaultTTL = 60 * time.Second
	}
	if c.Cache.MaxSize == 0 {
		c.Cache.MaxSize = 1000
	}
	if c.Cache.MaxEntryBytes == 0 {
		c.Cache.MaxEntryBytes = 64 << 10
	}
	if c.RateLimit.Enabled && c.RateLimit.Burst == 0 {
		b := int(c.RateLimit.RPS)
		if b < 1 {
			b = 1
		}
		c.RateLimit.Burst = b * 2
	}
	for i := range c.Backends {
		b := &c.Backends[i]
		if b.Protocol == "" {
			b.Protocol = ProtocolOpenAI
		}
		b.HealthCheck = strings.ToLower(strings.TrimSpace(b.HealthCheck))
		if b.HealthCheck == "" {
			b.HealthCheck = "on"
		}
		if b.HealthCheck != "off" && b.HealthPath == "" {
			b.HealthPath = "/healthz"
		}
		if b.HealthTimeout == 0 {
			b.HealthTimeout = 5 * time.Second
		}
		if b.Timeout == 0 {
			b.Timeout = 120 * time.Second
		}
		if b.Weight == 0 {
			b.Weight = 1
		}
	}
	for i := range c.Routes {
		r := &c.Routes[i]
		if r.Strategy == "" {
			r.Strategy = StrategyLatency
		}
		if r.RateLimit != nil && r.RateLimit.Burst == 0 {
			r.RateLimit.Burst = int(r.RateLimit.RPS)
			if r.RateLimit.Burst < 1 {
				r.RateLimit.Burst = 1
			}
			r.RateLimit.Burst *= 2
		}
		if r.Cache != nil && r.Cache.TTL == 0 {
			r.Cache.TTL = c.Cache.DefaultTTL
		}
		if r.Cache != nil && r.Cache.MatchBody == nil {
			mb := true
			r.Cache.MatchBody = &mb
		}
	}
	mg := &c.ModelGateway
	if mg.SlowLatency == 0 {
		mg.SlowLatency = 2500 * time.Millisecond
	}
	if mg.MaxFenLength == 0 {
		mg.MaxFenLength = 256
	}
	if mg.ChessASRBackend == "" {
		mg.ChessASRBackend = "chessasr"
	}
	if mg.MaiaBackend == "" {
		mg.MaiaBackend = "maia"
	}
	if mg.StockfishBackend == "" {
		mg.StockfishBackend = "stockfish"
	}
	if len(mg.MaiaBots) == 0 {
		mg.MaiaBots = []string{"chesstatic-800", "rohit"}
	}
	for i := range mg.Services {
		b := &mg.Services[i]
		b.HealthCheck = strings.ToLower(strings.TrimSpace(b.HealthCheck))
		if b.HealthCheck == "" {
			b.HealthCheck = "on"
		}
		if b.HealthCheck != "off" && b.HealthPath == "" {
			b.HealthPath = "/healthz"
		}
		if b.HealthTimeout == 0 {
			b.HealthTimeout = 2 * time.Second
		}
		if b.Timeout == 0 {
			b.Timeout = 10 * time.Second
		}
		if b.MaxBodyBytes == 0 {
			if b.Name == mg.ChessASRBackend {
				b.MaxBodyBytes = 2 << 20
			} else {
				b.MaxBodyBytes = 8 << 10
			}
		}
		if b.Capacity == 0 {
			b.Capacity = 1
		}
		if b.QueueTimeout == 0 {
			b.QueueTimeout = time.Second
		}
		if b.RateLimit != nil && b.RateLimit.Burst == 0 {
			b.RateLimit.Burst = int(b.RateLimit.RPS)
			if b.RateLimit.Burst < 1 {
				b.RateLimit.Burst = 1
			}
			b.RateLimit.Burst *= 2
		}
	}
}

// Validate checks the configuration for structural errors.
func (c *Config) Validate() error {
	var errs []error
	if len(c.Backends) == 0 && !(c.ModelGateway.Enabled && len(c.ModelGateway.Services) > 0) {
		errs = append(errs, errors.New("at least one backend is required"))
	}
	for _, proxy := range c.Server.TrustedProxies {
		if _, _, err := net.ParseCIDR(proxy); err != nil {
			if net.ParseIP(proxy) == nil {
				errs = append(errs, fmt.Errorf("server.trusted_proxies: invalid CIDR or IP %q", proxy))
			}
		}
	}
	seen := map[string]bool{}
	for _, b := range c.Backends {
		if b.Name == "" {
			errs = append(errs, errors.New("backend name is required"))
			continue
		}
		if seen[b.Name] {
			errs = append(errs, fmt.Errorf("duplicate backend name %q", b.Name))
		}
		seen[b.Name] = true
		if b.BaseURL == "" {
			errs = append(errs, fmt.Errorf("backend %q: base_url is required", b.Name))
		} else if u, err := url.Parse(b.BaseURL); err != nil || u.Scheme == "" || u.Host == "" {
			errs = append(errs, fmt.Errorf("backend %q: invalid base_url %q", b.Name, b.BaseURL))
		}
		if b.Protocol != ProtocolOpenAI && b.Protocol != ProtocolAnthropic {
			errs = append(errs, fmt.Errorf("backend %q: protocol must be %q or %q", b.Name, ProtocolOpenAI, ProtocolAnthropic))
		}
		if b.Weight < 0 {
			errs = append(errs, fmt.Errorf("backend %q: weight cannot be negative", b.Name))
		}
		switch strings.ToLower(strings.TrimSpace(b.HealthCheck)) {
		case "", "on", "off":
		default:
			errs = append(errs, fmt.Errorf("backend %q: health_check must be on or off", b.Name))
		}
		if b.HealthTimeout < 0 {
			errs = append(errs, fmt.Errorf("backend %q: health_timeout cannot be negative", b.Name))
		}
	}
	switch c.Logging.Level {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Errorf("logging.level %q invalid (debug|info|warn|error)", c.Logging.Level))
	}
	if c.Auth.Enabled && len(c.Auth.Keys) == 0 {
		errs = append(errs, errors.New("auth enabled but no keys configured"))
	}
	for i, r := range c.Routes {
		if r.Name == "" {
			errs = append(errs, errors.New("route name is required"))
			continue
		}
		switch r.Strategy {
		case StrategyLatency, StrategyWeighted, StrategyPriority:
		default:
			errs = append(errs, fmt.Errorf("route %q: invalid strategy %q", r.Name, r.Strategy))
		}
		for _, bn := range r.Backends {
			if !seen[bn] {
				errs = append(errs, fmt.Errorf("route %q: unknown backend %q", r.Name, bn))
			}
		}
		if len(r.Backends) == 0 {
			errs = append(errs, fmt.Errorf("route %q: at least one backend required", r.Name))
		}
		_ = i
	}
	errs = append(errs, c.validateModelGateway()...)
	return errors.Join(errs...)
}

func (c *Config) validateModelGateway() []error {
	mg := &c.ModelGateway
	var errs []error
	if !mg.Enabled && len(mg.Services) == 0 {
		return nil
	}
	seen := map[string]bool{}
	for _, b := range mg.Services {
		if b.Name == "" {
			errs = append(errs, errors.New("model_gateway: service name is required"))
			continue
		}
		if seen[b.Name] {
			errs = append(errs, fmt.Errorf("model_gateway: duplicate service name %q", b.Name))
		}
		seen[b.Name] = true
		if b.BaseURL == "" {
			errs = append(errs, fmt.Errorf("model_gateway service %q: base_url is required", b.Name))
		} else if u, err := url.Parse(b.BaseURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Errorf("model_gateway service %q: invalid base_url %q", b.Name, b.BaseURL))
		}
		switch b.HealthCheck {
		case "on", "off":
		default:
			errs = append(errs, fmt.Errorf("model_gateway service %q: health_check must be on or off", b.Name))
		}
		if b.HealthTimeout < 0 {
			errs = append(errs, fmt.Errorf("model_gateway service %q: health_timeout cannot be negative", b.Name))
		}
		if b.Timeout < 0 {
			errs = append(errs, fmt.Errorf("model_gateway service %q: timeout cannot be negative", b.Name))
		}
		if b.MaxBodyBytes <= 0 {
			errs = append(errs, fmt.Errorf("model_gateway service %q: max_body_bytes must be positive", b.Name))
		}
		if b.Capacity <= 0 {
			errs = append(errs, fmt.Errorf("model_gateway service %q: capacity must be positive", b.Name))
		}
		if b.MaxQueue < 0 {
			errs = append(errs, fmt.Errorf("model_gateway service %q: max_queue cannot be negative", b.Name))
		}
		if b.QueueTimeout < 0 {
			errs = append(errs, fmt.Errorf("model_gateway service %q: queue_timeout cannot be negative", b.Name))
		}
	}
	if mg.Enabled {
		if len(mg.Services) == 0 {
			errs = append(errs, errors.New("model_gateway: enabled but no services configured"))
		}
		for _, ref := range []struct{ field, name string }{
			{"chessasr_backend", mg.ChessASRBackend},
			{"maia_backend", mg.MaiaBackend},
			{"stockfish_backend", mg.StockfishBackend},
		} {
			if ref.name == "" || !seen[ref.name] {
				errs = append(errs, fmt.Errorf("model_gateway: %s references unknown service %q", ref.field, ref.name))
			}
		}
		if mg.MaxFenLength <= 0 || mg.MaxFenLength > 4096 {
			errs = append(errs, errors.New("model_gateway: max_fen_length must be between 1 and 4096"))
		}
		if len(mg.MaiaBots) == 0 {
			errs = append(errs, errors.New("model_gateway: maia_bots cannot be empty"))
		}
	}
	return errs
}

// Watch polls path every interval and calls onReload whenever the file's
// content hash changes. It returns a stop function. Parse errors are passed
// to onErr and do not stop watching; the previously loaded config stays live.
func Watch(path string, interval time.Duration, onReload func(*Config), onErr func(error)) (stop func()) {
	done := make(chan struct{})
	var mu sync.Mutex
	var lastHash [32]byte
	stop = func() { close(done) }

	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
			}
			h, err := hashFile(path)
			if err != nil {
				onErr(err)
				continue
			}
			mu.Lock()
			changed := h != lastHash
			mu.Unlock()
			if !changed {
				continue
			}
			cfg, err := LoadFile(path)
			if err != nil {
				onErr(err)
				continue
			}
			mu.Lock()
			lastHash = h
			mu.Unlock()
			onReload(cfg)
		}
	}()
	return stop
}

func hashFile(path string) ([32]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return [32]byte{}, err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return [32]byte{}, err
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}
