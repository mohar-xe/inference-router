// Package provider implements low-level HTTP clients for upstream inference
// backends. It handles protocol-specific request shaping (OpenAI-compatible
// vs Anthropic), auth, endpoint joining, model rewriting, and bounded
// concurrency. Retry, failover, and circuit breaking live one layer up in the
// router package.
package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"inference_router/internal/config"
)

// Endpoint names understood by the router.
const (
	EndpointChatCompletions = "chat/completions"
	EndpointCompletions     = "completions"
	EndpointEmbeddings      = "embeddings"
	EndpointModels          = "models"
	EndpointMessages        = "messages"
)

// Result is a completed non-streaming upstream response.
type Result struct {
	StatusCode int
	Header     http.Header
	Body       []byte
	Latency    time.Duration
}

// Stream is a streaming upstream response. Body yields SSE frames.
type Stream struct {
	StatusCode int
	Header     http.Header
	Body       io.ReadCloser
	Latency    time.Duration
}

// Backend executes requests against one upstream. It is safe for concurrent use.
type Backend struct {
	name          string
	baseURL       string
	apiVersion    string
	protocol      config.Protocol
	staticKey     string
	modelPrefix   string
	modelMap      []config.ModelMap
	headers       map[string]string
	timeout       time.Duration
	healthPath    string
	healthTimeout time.Duration

	client *http.Client
	sem    chan struct{}
}

// Options bundles the per-backend settings derived from config.
type Options struct {
	Name          string
	BaseURL       string
	APIVersion    string
	Protocol      config.Protocol
	APIKey        string
	ModelPrefix   string
	ModelMap      []config.ModelMap
	Headers       map[string]string
	Timeout       time.Duration
	Capacity      int
	HealthPath    string
	HealthTimeout time.Duration
	Transport     *http.Transport
}

// NewBackend builds a Backend from Options.
func NewBackend(opts Options) *Backend {
	if opts.Transport == nil {
		opts.Transport = DefaultTransport()
	}
	var sem chan struct{}
	if opts.Capacity > 0 {
		sem = make(chan struct{}, opts.Capacity)
	}
	return &Backend{
		name:          opts.Name,
		baseURL:       strings.TrimRight(opts.BaseURL, "/"),
		apiVersion:    strings.Trim(opts.APIVersion, "/"),
		protocol:      opts.Protocol,
		staticKey:     opts.APIKey,
		modelPrefix:   opts.ModelPrefix,
		modelMap:      opts.ModelMap,
		headers:       opts.Headers,
		timeout:       opts.Timeout,
		healthPath:    strings.Trim(opts.HealthPath, "/"),
		healthTimeout: opts.HealthTimeout,
		client: &http.Client{
			Transport: opts.Transport,
			// Pass 3xx responses through to the router/caller instead of
			// following upstream redirects internally.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		sem: sem,
	}
}

// DefaultTransport returns a production-tuned shared transport.
func DefaultTransport() *http.Transport {
	return &http.Transport{
		MaxIdleConns:          200,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: 0, // bounded by context, not transport (streaming)
		Proxy:                 http.ProxyFromEnvironment,
	}
}

// Name returns the backend name.
func (b *Backend) Name() string { return b.name }

// Protocol returns the backend's wire protocol.
func (b *Backend) Protocol() config.Protocol { return b.protocol }

// CloseIdleConnections closes pooled idle connections held by this backend's
// transport. In-flight requests are unaffected.
func (b *Backend) CloseIdleConnections() {
	if b.client != nil {
		b.client.CloseIdleConnections()
	}
}

// acquire books a capacity slot, waiting on ctx.
func (b *Backend) acquire(ctx context.Context) error {
	if b.sem == nil {
		return nil
	}
	select {
	case b.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *Backend) release() {
	if b.sem != nil {
		<-b.sem
	}
}

// doSend builds and executes a request, applying shaping. streaming controls
// whether the response body is read into memory or returned as a stream.
// Capacity slots are acquired/released by Do and Stream around the lifetime of
// the response body.
func (b *Backend) doSend(ctx context.Context, endpoint string, body []byte, header http.Header, streaming bool) (*http.Response, error) {
	req, err := b.buildRequest(ctx, endpoint, body, header, streaming)
	if err != nil {
		return nil, err
	}
	return b.client.Do(req)
}

// releaseOnClose wraps a stream body so its backend capacity slot is returned
// exactly once when the body is closed.
type releaseOnClose struct {
	io.ReadCloser
	release func()
	once    sync.Once
}

func (r *releaseOnClose) Close() error {
	err := r.ReadCloser.Close()
	r.once.Do(r.release)
	return err
}

// buildRequest constructs the upstream HTTP request with protocol shaping.
func (b *Backend) buildRequest(ctx context.Context, endpoint string, body []byte, header http.Header, streaming bool) (*http.Request, error) {
	body, err := b.shapeBody(endpoint, body, streaming)
	if err != nil {
		return nil, err
	}
	u, err := b.endpointURL(endpoint)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	b.applyHeaders(req, header)
	req.ContentLength = int64(len(body))
	return req, nil
}

// endpointURL joins base + version + endpoint into a URL.
func (b *Backend) endpointURL(endpoint string) (string, error) {
	var parts []string
	parts = append(parts, b.baseURL)
	if b.apiVersion != "" {
		parts = append(parts, b.apiVersion)
	}
	if endpoint = strings.Trim(endpoint, "/"); endpoint != "" {
		parts = append(parts, endpoint)
	}
	u := strings.Join(parts, "/")
	if _, err := url.Parse(u); err != nil {
		return "", err
	}
	return u, nil
}

// shapeBody applies protocol-specific body transformations: model rewriting
// and forcing the stream flag when streaming.
func (b *Backend) shapeBody(endpoint string, body []byte, streaming bool) ([]byte, error) {
	out := body
	needModel := b.modelPrefix != "" || len(b.modelMap) > 0
	if needModel || (streaming && !hasStreamFlag(body)) {
		// Parse only when a transformation is required.
		var obj map[string]any
		if err := json.Unmarshal(body, &obj); err != nil {
			// Not JSON we can reshape: pass through unchanged.
			return out, nil
		}
		if needModel {
			if m, ok := obj["model"].(string); ok {
				for _, mm := range b.modelMap {
					if mm.From == m {
						m = mm.To
						break
					}
				}
				if b.modelPrefix != "" && !strings.HasPrefix(m, b.modelPrefix) {
					m = b.modelPrefix + m
				}
				obj["model"] = m
			}
		}
		if streaming {
			obj["stream"] = true
		}
		re, err := json.Marshal(obj)
		if err != nil {
			return nil, err
		}
		out = re
	}
	return out, nil
}

func hasStreamFlag(body []byte) bool {
	// Cheap scan: "stream": true or "stream":true
	s := bytes.TrimSpace(body)
	idx := bytes.Index(s, []byte(`"stream"`))
	for idx >= 0 {
		rest := s[idx+8:]
		rest = bytes.TrimSpace(rest)
		if len(rest) >= 1 && rest[0] == ':' {
			v := bytes.TrimSpace(rest[1:])
			if bytes.HasPrefix(v, []byte("true")) {
				return true
			}
		}
		next := bytes.Index(rest, []byte(`"stream"`))
		if next < 0 {
			break
		}
		idx = next
		s = rest
	}
	return false
}

// applyHeaders sets auth, content-type, passthrough, and static backend headers.
func (b *Backend) applyHeaders(req *http.Request, in http.Header) {
	req.Header.Set("Content-Type", "application/json")
	// Backend-level header overrides win over passthrough.
	for k, v := range b.headers {
		req.Header.Set(k, v)
	}
	switch b.protocol {
	case config.ProtocolAnthropic:
		if req.Header.Get("x-api-key") == "" {
			if b.staticKey != "" {
				req.Header.Set("x-api-key", b.staticKey)
			} else if in != nil {
				if v := in.Get("x-api-key"); v != "" {
					req.Header.Set("x-api-key", v)
				} else if auth := in.Get("Authorization"); auth != "" {
					req.Header.Set("x-api-key", strings.TrimPrefix(auth, "Bearer "))
				}
			}
		}
		if req.Header.Get("anthropic-version") == "" {
			ver := b.apiVersion
			if ver == "" {
				ver = "2023-06-01"
			}
			req.Header.Set("anthropic-version", ver)
		}
	default: // openai-compatible
		if req.Header.Get("Authorization") == "" {
			if b.staticKey != "" {
				req.Header.Set("Authorization", "Bearer "+b.staticKey)
			} else if in != nil {
				if v := in.Get("Authorization"); v != "" {
					req.Header.Set("Authorization", v)
				} else if v := in.Get("x-api-key"); v != "" {
					req.Header.Set("Authorization", "Bearer "+v)
				}
			}
		}
	}
	// Passthrough: forward a curated set of caller headers.
	if in != nil {
		for _, h := range []string{
			"X-Request-Id", "OpenAI-Organization", "OpenAI-Project", "OpenAI-Beta",
			"User-Agent", "Accept-Encoding", "X-Stainless-Lang", "X-Stainless-Package-Version",
		} {
			if v := in.Get(h); v != "" {
				if req.Header.Get(h) == "" {
					req.Header.Set(h, v)
				}
			}
		}
	}
}

// Do executes a non-streaming request and reads the full response body.
// maxBodyBytes caps the response size; larger bodies error. The backend's
// configured Timeout bounds the whole call.
func (b *Backend) Do(ctx context.Context, endpoint string, body []byte, header http.Header, maxBodyBytes int64) (*Result, error) {
	start := time.Now()
	if b.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, b.timeout)
		defer cancel()
	}
	if err := b.acquire(ctx); err != nil {
		return nil, err
	}
	defer b.release()
	resp, err := b.doSend(ctx, endpoint, body, header, false)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	r := &Result{StatusCode: resp.StatusCode, Header: resp.Header}
	if maxBodyBytes <= 0 {
		maxBodyBytes = 64 << 20
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBodyBytes {
		return nil, fmt.Errorf("response body exceeds %d bytes", maxBodyBytes)
	}
	r.Body = data
	r.Latency = time.Since(start)
	return r, nil
}

// Stream opens a streaming request and returns the response stream without
// reading the body. The caller must close Body and drain it on cancellation.
func (b *Backend) Stream(ctx context.Context, endpoint string, body []byte, header http.Header) (*Stream, error) {
	start := time.Now()
	if err := b.acquire(ctx); err != nil {
		return nil, err
	}
	resp, err := b.doSend(ctx, endpoint, body, header, true)
	if err != nil {
		b.release()
		return nil, err
	}
	return &Stream{
		StatusCode: resp.StatusCode,
		Header:     resp.Header,
		Body:       &releaseOnClose{ReadCloser: resp.Body, release: b.release},
		Latency:    time.Since(start),
	}, nil
}

// HealthCheck performs a GET against baseURL + health_path and reports
// whether the backend answered 2xx.
func (b *Backend) HealthCheck(ctx context.Context) error {
	if b.healthPath == "" {
		return nil
	}
	if b.healthTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, b.healthTimeout)
		defer cancel()
	}
	u := b.baseURL + "/" + b.healthPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	// Static backend headers and auth apply to health probes too. Caller
	// credentials are never forwarded on background probes.
	for k, v := range b.headers {
		req.Header.Set(k, v)
	}
	switch b.protocol {
	case config.ProtocolAnthropic:
		if req.Header.Get("x-api-key") == "" && b.staticKey != "" {
			req.Header.Set("x-api-key", b.staticKey)
		}
		if req.Header.Get("anthropic-version") == "" {
			ver := b.apiVersion
			if ver == "" {
				ver = "2023-06-01"
			}
			req.Header.Set("anthropic-version", ver)
		}
	default:
		if req.Header.Get("Authorization") == "" && b.staticKey != "" {
			req.Header.Set("Authorization", "Bearer "+b.staticKey)
		}
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return fmt.Errorf("health check returned %d", resp.StatusCode)
}
