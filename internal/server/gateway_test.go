package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"inference_router/internal/config"
)

type gwHarness struct {
	s      *Server
	ts     *httptest.Server
	logBuf *bytes.Buffer
	health map[string]*atomic.Bool
	upURL  map[string]string
}

func newGwHarness(t *testing.T, mutate func(*config.Config, map[string]string), audio, maia, stock http.HandlerFunc) *gwHarness {
	t.Helper()
	health := map[string]*atomic.Bool{
		"chessasr":  new(atomic.Bool),
		"maia":      new(atomic.Bool),
		"stockfish": new(atomic.Bool),
	}
	for _, v := range health {
		v.Store(true)
	}
	paths := map[string]string{"chessasr": "/health", "maia": "/healthz", "stockfish": "/healthz"}
	defaults := map[string]http.HandlerFunc{
		"chessasr": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"text":"qb4"}`)
		},
		"maia": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"uci":"d2d4","san":"d4","p":0.09,"winProb":0.43,"bot":"rohit","secret":"leak"}`)
		},
		"stockfish": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"bestmove":"e2e4","pv":["e2e4","e7e5"],"scoreCp":37,"mate":null,"depth":10,"nodes":123,"secret":"leak"}`)
		},
	}
	handlers := map[string]http.HandlerFunc{"chessasr": audio, "maia": maia, "stockfish": stock}
	upURL := map[string]string{}
	for _, name := range []string{"chessasr", "maia", "stockfish"} {
		name := name
		h := handlers[name]
		if h == nil {
			h = defaults[name]
		}
		hp := paths[name]
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == hp {
				if health[name].Load() {
					w.WriteHeader(http.StatusOK)
				} else {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
				return
			}
			h(w, r)
		}))
		t.Cleanup(up.Close)
		upURL[name] = up.URL
	}

	cfg := &config.Config{}
	cfg.Server.Addr = ":0"
	cfg.Server.MaxBodyBytes = 10 << 20
	cfg.Logging.Level = "debug"
	cfg.Logging.JSON = true
	cfg.Breaker.Enabled = false
	cfg.Auth.Enabled = false
	cfg.Cache.Enabled = false
	cfg.ModelGateway = config.ModelGateway{
		Enabled:          true,
		SlowLatency:      time.Second,
		MaxFenLength:     256,
		ChessASRBackend:  "chessasr",
		MaiaBackend:      "maia",
		StockfishBackend: "stockfish",
		MaiaBots:         []string{"chesstatic-800", "rohit"},
		Services: []config.ModelBackend{
			{Name: "chessasr", BaseURL: upURL["chessasr"], HealthPath: "/health", HealthCheck: "on", HealthTimeout: 200 * time.Millisecond, Timeout: 2 * time.Second, MaxBodyBytes: 2 << 20, Capacity: 1, MaxQueue: 2, QueueTimeout: 500 * time.Millisecond},
			{Name: "maia", BaseURL: upURL["maia"], HealthPath: "/healthz", HealthCheck: "on", HealthTimeout: 200 * time.Millisecond, Timeout: 2 * time.Second, MaxBodyBytes: 8 << 10, Capacity: 1, MaxQueue: 2, QueueTimeout: 500 * time.Millisecond},
			{Name: "stockfish", BaseURL: upURL["stockfish"], HealthPath: "/healthz", HealthCheck: "on", HealthTimeout: 200 * time.Millisecond, Timeout: 2 * time.Second, MaxBodyBytes: 8 << 10, Capacity: 1, MaxQueue: 2, QueueTimeout: 500 * time.Millisecond},
		},
	}
	if mutate != nil {
		mutate(cfg, upURL)
	}
	buf := &bytes.Buffer{}
	s, err := New(cfg, NewLogger(buf, cfg.Logging.Level, cfg.Logging.JSON))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return &gwHarness{s: s, ts: ts, logBuf: buf, health: health, upURL: upURL}
}

func (h *gwHarness) do(t *testing.T, method, path string, body io.Reader, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, h.ts.URL+path, body)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, b
}

func decodeErrCode(t *testing.T, body []byte) (string, map[string]any) {
	t.Helper()
	var doc struct {
		Error map[string]any `json:"error"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("error body not JSON: %v: %s", err, body)
	}
	code, _ := doc.Error["code"].(string)
	return code, doc.Error
}

func multipartBody(t *testing.T, content string) (string, string) {
	t.Helper()
	var b bytes.Buffer
	mw := multipart.NewWriter(&b)
	fw, err := mw.CreateFormFile("file", "clip.wav")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fw.Write([]byte(content))
	_ = mw.WriteField("language", "en")
	_ = mw.Close()
	return b.String(), mw.FormDataContentType()
}

func TestGatewayAudioSuccessHeadersAndMultipartPassthrough(t *testing.T) {
	var gotPath, gotQuery, gotCT string
	var gotBody []byte
	var hits atomic.Int64
	h := newGwHarness(t, nil, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotCT = r.Header.Get("Content-Type")
		gotBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"text":"qb4","extra":"leak"}`)
	}, nil, nil)
	body, ct := multipartBody(t, "RIFF-AUDIO-BYTES")
	resp, respBody := h.do(t, http.MethodPost, "/v1/audio/transcriptions?language=en&response_format=json", strings.NewReader(body), map[string]string{
		"Content-Type": ct,
		"X-Request-Id": "req-123",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, respBody)
	}
	if hits.Load() != 1 {
		t.Fatalf("upstream hits=%d", hits.Load())
	}
	if gotPath != "/v1/audio/transcriptions" || gotQuery != "language=en&response_format=json" {
		t.Fatalf("upstream path=%q query=%q", gotPath, gotQuery)
	}
	if gotCT != ct {
		t.Fatalf("content-type not preserved: got %q want %q", gotCT, ct)
	}
	if string(gotBody) != body {
		t.Fatal("multipart body bytes were rewritten")
	}
	var out map[string]string
	if err := json.Unmarshal(respBody, &out); err != nil {
		t.Fatalf("response JSON: %v %s", err, respBody)
	}
	if out["text"] != "qb4" || len(out) != 1 {
		t.Fatalf("response not normalized: %s", respBody)
	}
	for _, hdr := range []string{"X-Request-Id", "X-Stb-Model", "X-Stb-Inference-Ms", "X-Stb-Queue-Wait-Ms", "X-Stb-Queue-Depth", "X-Stb-Load", "X-Stb-Circuit"} {
		if resp.Header.Get(hdr) == "" {
			t.Fatalf("missing header %s", hdr)
		}
	}
	if resp.Header.Get("X-Request-Id") != "req-123" || resp.Header.Get("X-Stb-Model") != "chess-asr-v1" {
		t.Fatalf("bad headers: id=%q model=%q", resp.Header.Get("X-Request-Id"), resp.Header.Get("X-Stb-Model"))
	}
	if resp.Header.Get("X-Stb-Load") != "ok" || resp.Header.Get("X-Stb-Circuit") != "closed" {
		t.Fatalf("load=%q circuit=%q", resp.Header.Get("X-Stb-Load"), resp.Header.Get("X-Stb-Circuit"))
	}
	if resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("cache-control=%q", resp.Header.Get("Cache-Control"))
	}
}

func TestGatewayAudioValidation(t *testing.T) {
	var hits atomic.Int64
	h := newGwHarness(t, nil, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		fmt.Fprint(w, `{"text":"e4"}`)
	}, nil, nil)
	body, ct := multipartBody(t, "audio")

	resp, respBody := h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": "audio/wav"})
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("wrong content-type status=%d body=%s", resp.StatusCode, respBody)
	}
	if code, _ := decodeErrCode(t, respBody); code != "invalid_request" {
		t.Fatalf("code=%q", code)
	}
	if resp.Header.Get("Cache-Control") != "no-store" || resp.Header.Get("X-Stb-Model") != "chess-asr-v1" {
		t.Fatal("missing model headers on validation error")
	}

	resp, respBody = h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": "multipart/form-data"})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing boundary status=%d body=%s", resp.StatusCode, respBody)
	}

	resp, respBody = h.do(t, http.MethodPost, "/v1/audio/transcriptions?model=other", strings.NewReader(body), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown query status=%d body=%s", resp.StatusCode, respBody)
	}
	resp, respBody = h.do(t, http.MethodPost, "/v1/audio/transcriptions?response_format=text", strings.NewReader(body), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unsupported response_format status=%d body=%s", resp.StatusCode, respBody)
	}
	resp, respBody = h.do(t, http.MethodPost, "/v1/audio/transcriptions?language=en%22%20bad", strings.NewReader(body), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid language status=%d body=%s", resp.StatusCode, respBody)
	}

	big := strings.Repeat("x", (2<<20)+1)
	resp, respBody = h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(big), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized status=%d body=%s", resp.StatusCode, respBody)
	}
	if code, _ := decodeErrCode(t, respBody); code != "too_large" {
		t.Fatalf("oversized code=%q", code)
	}
	if hits.Load() != 0 {
		t.Fatalf("rejected requests reached upstream %d times", hits.Load())
	}
}

func TestGatewayAuthMethodNotFoundStatus(t *testing.T) {
	h := newGwHarness(t, func(c *config.Config, _ map[string]string) {
		c.Auth.Enabled = true
		c.Auth.Keys = []string{"test-key"}
	}, nil, nil, nil)
	body, ct := multipartBody(t, "audio")
	auth := map[string]string{"Authorization": "Bearer test-key", "Content-Type": ct}

	// Gateway endpoints cannot be made unauthenticated via exempt_paths.
	h2 := newGwHarness(t, func(c *config.Config, _ map[string]string) {
		c.Auth.Enabled = true
		c.Auth.Keys = []string{"test-key"}
		c.Auth.ExemptPaths = []string{"/v1/status", "/v1/audio/transcriptions", "/healthz"}
	}, nil, nil, nil)
	for _, p := range []string{"/v1/status", "/v1/audio/transcriptions"} {
		resp, respBody := h2.do(t, http.MethodGet, p, nil, nil)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("exempt %s status=%d body=%s", p, resp.StatusCode, respBody)
		}
	}
	resp, respBody := h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no auth status=%d", resp.StatusCode)
	}
	if code, _ := decodeErrCode(t, respBody); code != "unauthorized" {
		t.Fatalf("auth error code=%q body=%s", code, respBody)
	}
	resp, _ = h.do(t, http.MethodGet, "/v1/audio/transcriptions", nil, map[string]string{"Authorization": "Bearer test-key"})
	if resp.StatusCode != http.StatusMethodNotAllowed || resp.Header.Get("Allow") != "POST" {
		t.Fatalf("method status=%d allow=%q", resp.StatusCode, resp.Header.Get("Allow"))
	}
	resp, respBody = h.do(t, http.MethodPost, "/v1/chess/unknown/move", strings.NewReader(`{}`), auth)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown path status=%d body=%s", resp.StatusCode, respBody)
	}
	if code, _ := decodeErrCode(t, respBody); code != "invalid_request" {
		t.Fatalf("404 code=%q", code)
	}
	for _, p := range []string{"/v1/chess/stockfish/analyze", "/v1/audio/other", "/v1/status/extra"} {
		resp, respBody = h.do(t, http.MethodPost, p, strings.NewReader(`{}`), auth)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("%s status=%d body=%s", p, resp.StatusCode, respBody)
		}
		if code, _ := decodeErrCode(t, respBody); code != "invalid_request" {
			t.Fatalf("%s 404 code=%q", p, code)
		}
	}

	resp, _ = h.do(t, http.MethodGet, "/v1/status", nil, nil)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status without auth=%d", resp.StatusCode)
	}
	resp, respBody = h.do(t, http.MethodPost, "/v1/status", strings.NewReader("{}"), map[string]string{"Authorization": "Bearer test-key"})
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("status POST=%d", resp.StatusCode)
	}
	resp, respBody = h.do(t, http.MethodGet, "/v1/status", nil, map[string]string{"Authorization": "Bearer test-key"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status status=%d body=%s", resp.StatusCode, respBody)
	}
	var st struct {
		Version  string `json:"version"`
		Load     string `json:"load"`
		Backends map[string]struct {
			Model         string  `json:"model"`
			Healthy       bool    `json:"healthy"`
			InFlight      int     `json:"in_flight"`
			Capacity      int     `json:"capacity"`
			QueueDepth    int     `json:"queue_depth"`
			QueueMax      int     `json:"queue_max"`
			EWMALatencyMs int64   `json:"ewma_latency_ms"`
			CircuitState  string  `json:"circuit_state"`
			LastSuccessAt *string `json:"last_success_at"`
			LastErrorAt   *string `json:"last_error_at"`
		} `json:"backends"`
	}
	if err := json.Unmarshal(respBody, &st); err != nil {
		t.Fatalf("status JSON: %v %s", err, respBody)
	}
	if st.Version == "" || st.Load == "" || len(st.Backends) != 3 {
		t.Fatalf("status shape: %+v", st)
	}
	b := st.Backends["chessasr"]
	if b.Model != "chess-asr-v1" || b.Capacity != 1 || b.QueueMax != 2 || !b.Healthy || b.CircuitState != "closed" {
		t.Fatalf("chessasr status: %+v", b)
	}
	for _, leak := range []string{"127.0.0.1", "http://", "/health", "test-key"} {
		if strings.Contains(string(respBody), leak) {
			t.Fatalf("status leaked %q: %s", leak, respBody)
		}
	}
}

func TestGatewayMaiaAndStockfish(t *testing.T) {
	var maiaPayload map[string]any
	var stockPayload map[string]any
	var maiaHits, stockHits atomic.Int64
	h := newGwHarness(t, nil,
		nil,
		func(w http.ResponseWriter, r *http.Request) {
			maiaHits.Add(1)
			if r.URL.Path != "/move" {
				t.Errorf("maia path=%q", r.URL.Path)
			}
			_ = json.NewDecoder(r.Body).Decode(&maiaPayload)
			fmt.Fprint(w, `{"uci":"d2d4","san":"d4","p":0.09,"winProb":0.43,"bot":"rohit","secret":"leak"}`)
		},
		func(w http.ResponseWriter, r *http.Request) {
			stockHits.Add(1)
			if r.URL.Path != "/move" {
				t.Errorf("stockfish path=%q", r.URL.Path)
			}
			_ = json.NewDecoder(r.Body).Decode(&stockPayload)
			fmt.Fprint(w, `{"bestmove":"e2e4","pv":["e2e4","e7e5"],"scoreCp":37,"mate":null,"depth":10,"nodes":123,"secret":"leak"}`)
		},
	)

	fen := "rnbqkbnr/pppppppp/8/8/8/8/PPPPPPPP/RNBQKBNR w KQkq - 0 1"
	maiaReq := fmt.Sprintf(`{"fen":%q,"bot":"rohit","temperature":0.5,"seed":42}`, fen)
	resp, respBody := h.do(t, http.MethodPost, "/v1/chess/maia/move", strings.NewReader(maiaReq), map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("maia status=%d body=%s", resp.StatusCode, respBody)
	}
	if maiaHits.Load() != 1 || maiaPayload["fen"] != fen || maiaPayload["bot"] != "rohit" || maiaPayload["temperature"] != 0.5 || maiaPayload["seed"] != float64(42) {
		t.Fatalf("maia upstream payload=%v", maiaPayload)
	}
	var mOut map[string]any
	_ = json.Unmarshal(respBody, &mOut)
	if _, bad := mOut["secret"]; bad || mOut["uci"] != "d2d4" || mOut["san"] != "d4" || mOut["bot"] != "rohit" {
		t.Fatalf("maia response not allowlisted: %s", respBody)
	}
	if resp.Header.Get("X-Stb-Model") != "maia" {
		t.Fatalf("model header=%q", resp.Header.Get("X-Stb-Model"))
	}

	stockReq := fmt.Sprintf(`{"fen":%q,"skill":12,"elo":1800,"depth":8,"movetime_ms":250,"timeout_ms":1500}`, fen)
	resp, respBody = h.do(t, http.MethodPost, "/v1/chess/stockfish/move", strings.NewReader(stockReq), map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stockfish status=%d body=%s", resp.StatusCode, respBody)
	}
	if stockHits.Load() != 1 || stockPayload["fen"] != fen || stockPayload["skill"] != float64(12) || stockPayload["movetime_ms"] != float64(250) {
		t.Fatalf("stockfish upstream payload=%v", stockPayload)
	}
	var sOut map[string]any
	_ = json.Unmarshal(respBody, &sOut)
	if _, bad := sOut["secret"]; bad || sOut["bestmove"] != "e2e4" || sOut["uci"] != "e2e4" || sOut["depth"] != float64(10) || sOut["mate"] != nil {
		t.Fatalf("stockfish response not allowlisted: %s", respBody)
	}
	if resp.Header.Get("X-Stb-Model") != "stockfish" {
		t.Fatalf("model header=%q", resp.Header.Get("X-Stb-Model"))
	}

	// Maia validation.
	badMaia := []string{
		fmt.Sprintf(`{"fen":%q,"bot":"nope"}`, fen),
		fmt.Sprintf(`{"fen":%q,"temperature":9}`, fen),
		`{"fen":""}`,
		fmt.Sprintf(`{"fen":%q,"extra":1}`, fen),
		fmt.Sprintf(`{"fen":"%s"}`, strings.Repeat("a", 300)),
		fmt.Sprintf(`{"fen":%q,"seed":1.5}`, fen),
		`{"fen":"not a fen"}`,
		`{"fen":"8/8/8/8/8/8/8/8 w - - 0 1 extra"}`,
	}
	for _, body := range badMaia {
		resp, respBody = h.do(t, http.MethodPost, "/v1/chess/maia/move", strings.NewReader(body), map[string]string{"Content-Type": "application/json"})
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("bad maia body %s => %d %s", body, resp.StatusCode, respBody)
		}
	}
	big := strings.Repeat(" ", 8193)
	resp, respBody = h.do(t, http.MethodPost, "/v1/chess/maia/move", strings.NewReader(big), map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("maia oversized=%d %s", resp.StatusCode, respBody)
	}
	resp, _ = h.do(t, http.MethodPost, "/v1/chess/maia/move", strings.NewReader(maiaReq), map[string]string{"Content-Type": "text/plain"})
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("maia wrong ct=%d", resp.StatusCode)
	}

	// Stockfish validation.
	badStock := []string{
		fmt.Sprintf(`{"fen":%q,"skill":21}`, fen),
		fmt.Sprintf(`{"fen":%q,"elo":1319}`, fen),
		fmt.Sprintf(`{"fen":%q,"depth":21}`, fen),
		fmt.Sprintf(`{"fen":%q,"movetime_ms":49}`, fen),
		fmt.Sprintf(`{"fen":%q,"timeout_ms":10001}`, fen),
		fmt.Sprintf(`{"fen":%q,"unknown":1}`, fen),
	}
	for _, body := range badStock {
		resp, respBody = h.do(t, http.MethodPost, "/v1/chess/stockfish/move", strings.NewReader(body), map[string]string{"Content-Type": "application/json"})
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("bad stockfish body %s => %d %s", body, resp.StatusCode, respBody)
		}
	}
	if maiaHits.Load() != 1 || stockHits.Load() != 1 {
		t.Fatalf("invalid requests reached upstream: maia=%d stock=%d", maiaHits.Load(), stockHits.Load())
	}
}

func TestGatewayQueueSaturationAndRelease(t *testing.T) {
	release := make(chan struct{})
	var hits atomic.Int64
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	h := newGwHarness(t, nil, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		<-release
		fmt.Fprint(w, `{"text":"e4"}`)
	}, nil, nil)
	body, ct := multipartBody(t, "audio")

	var wg sync.WaitGroup
	statuses := make(chan int, 3)
	start := func() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, _ := h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": ct})
			statuses <- resp.StatusCode
		}()
	}
	start() // in flight
	time.Sleep(40 * time.Millisecond)
	start() // queue 1
	start() // queue 2
	time.Sleep(60 * time.Millisecond)

	resp, respBody := h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("saturated status=%d body=%s", resp.StatusCode, respBody)
	}
	if code, errObj := decodeErrCode(t, respBody); code != "overloaded" || errObj["retry_after_ms"].(float64) <= 0 {
		t.Fatalf("saturated body=%s", respBody)
	}
	if resp.Header.Get("Retry-After") == "" || resp.Header.Get("X-Stb-Load") != "overloaded" || resp.Header.Get("X-Stb-Circuit") != "closed" {
		t.Fatalf("overload headers: retry=%q load=%q circuit=%q", resp.Header.Get("Retry-After"), resp.Header.Get("X-Stb-Load"), resp.Header.Get("X-Stb-Circuit"))
	}
	if hits.Load() != 1 {
		t.Fatalf("saturated request should not reach upstream, hits=%d", hits.Load())
	}
	unblock()
	wg.Wait()
	close(statuses)
	for st := range statuses {
		if st != http.StatusOK {
			t.Fatalf("queued request status=%d", st)
		}
	}
	if hits.Load() != 3 {
		t.Fatalf("expected 3 upstream hits after release, got %d", hits.Load())
	}
	// Slot must be released after completion.
	resp, respBody = h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("post-release request status=%d body=%s", resp.StatusCode, respBody)
	}
}

func TestGatewayQueueTimeoutAndRateLimit(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var hits atomic.Int64
	h := newGwHarness(t, func(c *config.Config, _ map[string]string) {
		c.ModelGateway.Services[0].QueueTimeout = 80 * time.Millisecond
	}, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if hits.Load() == 1 {
			<-release
		}
		fmt.Fprint(w, `{"text":"e4"}`)
	}, nil, nil)
	body, ct := multipartBody(t, "audio")

	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, _ := h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": ct})
		if resp.StatusCode != http.StatusOK {
			t.Errorf("first request status=%d", resp.StatusCode)
		}
	}()
	time.Sleep(30 * time.Millisecond)
	resp, respBody := h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("queue timeout status=%d body=%s", resp.StatusCode, respBody)
	}
	if code, _ := decodeErrCode(t, respBody); code != "overloaded" {
		t.Fatalf("queue timeout code=%q", code)
	}
	unblock()
	<-done

	// Rate limit distinction: 429 rate_limited with Retry-After, no upstream hit.
	hits.Store(0)
	h2 := newGwHarness(t, func(c *config.Config, _ map[string]string) {
		c.RateLimit.Enabled = true
		c.RateLimit.RPS = 0.001
		c.RateLimit.Burst = 1
		c.RateLimit.Keys = []string{"ip"}
	}, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		fmt.Fprint(w, `{"text":"e4"}`)
	}, nil, nil)
	resp, respBody = h2.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first rate-limit request status=%d body=%s", resp.StatusCode, respBody)
	}
	resp, respBody = h2.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("rate limit status=%d body=%s", resp.StatusCode, respBody)
	}
	if code, _ := decodeErrCode(t, respBody); code != "rate_limited" {
		t.Fatalf("rate limit code=%q", code)
	}
	if resp.Header.Get("Retry-After") == "" || resp.Header.Get("X-Stb-Model") != "chess-asr-v1" {
		t.Fatalf("rate limit headers Retry-After=%q model=%q", resp.Header.Get("Retry-After"), resp.Header.Get("X-Stb-Model"))
	}
	if hits.Load() != 1 {
		t.Fatalf("rate-limited request reached upstream, hits=%d", hits.Load())
	}
}

func TestGatewayTimeoutNoRetryAndUnhealthy(t *testing.T) {
	var hits atomic.Int64
	h := newGwHarness(t, func(c *config.Config, _ map[string]string) {
		c.ModelGateway.Services[0].Timeout = 60 * time.Millisecond
	}, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(200 * time.Millisecond)
		fmt.Fprint(w, `{"text":"e4"}`)
	}, nil, nil)
	body, ct := multipartBody(t, "audio")
	resp, respBody := h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("timeout status=%d body=%s", resp.StatusCode, respBody)
	}
	if code, _ := decodeErrCode(t, respBody); code != "timeout" {
		t.Fatalf("timeout code=%q", code)
	}
	if resp.Header.Get("Retry-After") == "" || resp.Header.Get("X-Stb-Model") != "chess-asr-v1" {
		t.Fatal("timeout missing headers")
	}
	if hits.Load() != 1 {
		t.Fatalf("timed-out POST was retried: hits=%d", hits.Load())
	}

	// Health gate: unhealthy backend rejected without load or upstream call.
	h2 := newGwHarness(t, func(c *config.Config, _ map[string]string) {
		c.Server.RequireHealthyBackend = true
	}, nil, nil, nil)
	h2.health["chessasr"].Store(false)
	h2.s.currentGateway().CheckHealth(context.Background())
	resp, respBody = h2.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("unhealthy status=%d body=%s", resp.StatusCode, respBody)
	}
	if code, _ := decodeErrCode(t, respBody); code != "unavailable" {
		t.Fatalf("unhealthy code=%q", code)
	}
	if resp.Header.Get("X-Stb-Load") != "overloaded" {
		t.Fatalf("unhealthy load header=%q", resp.Header.Get("X-Stb-Load"))
	}
	// Readiness reflects gateway service health when no text backends exist.
	h2.health["chessasr"].Store(false)
	h2.health["maia"].Store(false)
	h2.health["stockfish"].Store(false)
	h2.s.currentGateway().CheckHealth(context.Background())
	resp, _ = h2.do(t, http.MethodGet, "/readyz", nil, nil)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("readyz with all gateway models unhealthy=%d", resp.StatusCode)
	}
	// Health probes must not count as load.
	h2.health["chessasr"].Store(true)
	h2.s.currentGateway().CheckHealth(context.Background())
	resp, _ = h2.do(t, http.MethodGet, "/readyz", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("readyz with healthy gateway model=%d", resp.StatusCode)
	}
	resp, respBody = h2.do(t, http.MethodGet, "/v1/status", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status when gateway open=%d", resp.StatusCode)
	}
	var st struct {
		Backends map[string]struct {
			Healthy  bool `json:"healthy"`
			InFlight int  `json:"in_flight"`
			Queue    int  `json:"queue_depth"`
			Capacity int  `json:"capacity"`
		} `json:"backends"`
	}
	_ = json.Unmarshal(respBody, &st)
	b := st.Backends["chessasr"]
	if !b.Healthy || b.InFlight != 0 || b.Queue != 0 || b.Capacity != 1 {
		t.Fatalf("health check polluted load: %+v", b)
	}
}

func TestGatewayCircuitOpen(t *testing.T) {
	var hits atomic.Int64
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(200)
			return
		}
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"error":"boom"}`)
	}))
	defer up.Close()
	cfg := &config.Config{}
	cfg.Logging.Level = "error"
	cfg.Breaker.Enabled = true
	cfg.Breaker.Window = time.Minute
	cfg.Breaker.MinSamples = 1
	cfg.Breaker.FailureThreshold = 1
	cfg.Breaker.FailureRate = 0.5
	cfg.Breaker.Cooldown = time.Minute
	cfg.Breaker.HalfOpenMax = 1
	cfg.Breaker.SuccessThreshold = 1
	cfg.ModelGateway = config.ModelGateway{
		Enabled: true, SlowLatency: time.Second, MaxFenLength: 256,
		ChessASRBackend: "chessasr", MaiaBackend: "maia", StockfishBackend: "stockfish",
		MaiaBots: []string{"chesstatic-800", "rohit"},
		Services: []config.ModelBackend{
			{Name: "chessasr", BaseURL: up.URL, HealthPath: "/health", HealthCheck: "on", HealthTimeout: time.Second, Timeout: time.Second, MaxBodyBytes: 2 << 20, Capacity: 1, MaxQueue: 0, QueueTimeout: time.Second},
		},
	}
	// Add the two other services pointing at the same mock.
	cfg.ModelGateway.Services = append(cfg.ModelGateway.Services,
		config.ModelBackend{Name: "maia", BaseURL: up.URL, HealthPath: "/health", HealthCheck: "on", HealthTimeout: time.Second, Timeout: time.Second, MaxBodyBytes: 8 << 10, Capacity: 1, MaxQueue: 0, QueueTimeout: time.Second},
		config.ModelBackend{Name: "stockfish", BaseURL: up.URL, HealthPath: "/health", HealthCheck: "on", HealthTimeout: time.Second, Timeout: time.Second, MaxBodyBytes: 8 << 10, Capacity: 1, MaxQueue: 0, QueueTimeout: time.Second},
	)
	s, err := New(cfg, NewLogger(io.Discard, "error", false))
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	body, ct := multipartBody(t, "audio")
	send := func() (*http.Response, []byte) {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/audio/transcriptions", strings.NewReader(body))
		req.Header.Set("Content-Type", ct)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp, b
	}
	resp, respBody := send()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("first (500) status=%d body=%s", resp.StatusCode, respBody)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits=%d", hits.Load())
	}
	resp, respBody = send()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("circuit open status=%d body=%s", resp.StatusCode, respBody)
	}
	if resp.Header.Get("X-Stb-Circuit") != "open" || resp.Header.Get("X-Stb-Load") != "overloaded" {
		t.Fatalf("circuit headers: %q %q", resp.Header.Get("X-Stb-Circuit"), resp.Header.Get("X-Stb-Load"))
	}
	if hits.Load() != 1 {
		t.Fatalf("open circuit still called upstream: hits=%d", hits.Load())
	}
}

func TestGatewayLogsDoNotLeakBodies(t *testing.T) {
	h := newGwHarness(t, nil, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"text":"SECRET_TRANSCRIPT"}`)
	}, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"uci":"e2e4","bot":"rohit"}`)
	}, nil)
	body, ct := multipartBody(t, "SECRET_AUDIO_BYTES")
	h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), map[string]string{"Content-Type": ct})
	fen := "SECRET_FEN_MARKER w - - 0 1"
	h.do(t, http.MethodPost, "/v1/chess/maia/move", strings.NewReader(fmt.Sprintf(`{"fen":%q}`, fen)), map[string]string{"Content-Type": "application/json"})
	logs := h.logBuf.String()
	if logs == "" {
		t.Fatal("expected request logs")
	}
	for _, secret := range []string{"SECRET_TRANSCRIPT", "SECRET_AUDIO_BYTES", "SECRET_FEN_MARKER"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("logs leaked %q:\n%s", secret, logs)
		}
	}
	for _, field := range []string{`"queue_wait_ms"`, `"inference_ms"`, `"model":"chess-asr-v1"`} {
		if !strings.Contains(logs, field) {
			t.Fatalf("model request log missing %s:\n%s", field, logs)
		}
	}
	render := h.s.metrics.Render()
	for _, metric := range []string{"router_model_requests_total", "router_model_inference_seconds", "router_model_queue_wait_seconds", "router_model_in_flight", "router_model_ewma_latency_seconds"} {
		if !strings.Contains(render, metric) {
			t.Fatalf("missing metric %s:\n%s", metric, render)
		}
	}
}

func TestGatewayTrustedProxyIdentity(t *testing.T) {
	body, ct := multipartBody(t, "audio")
	limitCfg := func(c *config.Config, _ map[string]string) {
		c.RateLimit.Enabled = true
		c.RateLimit.RPS = 0.001
		c.RateLimit.Burst = 1
		c.RateLimit.Keys = []string{"ip"}
	}
	h := newGwHarness(t, limitCfg, nil, nil, nil)
	headers := func(ip string) map[string]string {
		return map[string]string{"Content-Type": ct, "X-Forwarded-For": ip, "CF-Connecting-IP": ip}
	}
	resp, _ := h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), headers("203.0.113.1"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first status=%d", resp.StatusCode)
	}
	// Untrusted proxy: spoofed XFF must not create a fresh bucket.
	resp, _ = h.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), headers("203.0.113.2"))
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("untrusted header spoof was trusted: status=%d", resp.StatusCode)
	}

	h2 := newGwHarness(t, func(c *config.Config, _ map[string]string) {
		limitCfg(c, nil)
		c.Server.TrustedProxies = []string{"127.0.0.1/32", "::1/128"}
	}, nil, nil, nil)
	resp, _ = h2.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), headers("203.0.113.1"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("trusted first status=%d", resp.StatusCode)
	}
	resp, _ = h2.do(t, http.MethodPost, "/v1/audio/transcriptions", strings.NewReader(body), headers("203.0.113.2"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("trusted proxy client IP not distinguished: status=%d", resp.StatusCode)
	}
}
