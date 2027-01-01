package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"mime"
	"net/url"
	"strconv"
	"strings"
	"time"

	"net/http"

	"inference_router/internal/config"
	"inference_router/internal/gateway"
	"inference_router/internal/ratelimit"
)

const gatewayVersion = "devel"

// Version is injected by main at startup and exposed by GET /v1/status.
var Version = gatewayVersion

func writeModelError(w http.ResponseWriter, status int, code, message string, retryAfter time.Duration) {
	body := map[string]any{
		"error": map[string]any{
			"code":           code,
			"message":        message,
			"retry_after_ms": retryAfterMillis(retryAfter),
		},
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	if status == http.StatusTooManyRequests || (status == http.StatusServiceUnavailable && retryAfter > 0) || status == http.StatusGatewayTimeout {
		if retryAfter <= 0 {
			retryAfter = time.Second
		}
		h.Set("Retry-After", strconv.Itoa(retryAfterSeconds(retryAfter)))
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func retryAfterSeconds(d time.Duration) int {
	if d <= 0 {
		return 0
	}
	secs := int(math.Ceil(d.Seconds()))
	if secs < 1 {
		secs = 1
	}
	return secs
}

func retryAfterMillis(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	ms := d.Milliseconds()
	if ms < 1 {
		ms = 1
	}
	return ms
}

func setModelHeaders(w http.ResponseWriter, svc *gateway.Service, meta gateway.Meta) {
	h := w.Header()
	h.Set("Cache-Control", "no-store")
	if svc != nil {
		h.Set("X-Stb-Model", svc.ModelID())
	}
	h.Set("X-Stb-Inference-Ms", strconv.FormatInt(meta.Inference.Milliseconds(), 10))
	h.Set("X-Stb-Queue-Wait-Ms", strconv.FormatInt(meta.QueueWait.Milliseconds(), 10))
	h.Set("X-Stb-Queue-Depth", strconv.Itoa(meta.QueueDepth))
	h.Set("X-Stb-Load", meta.Load)
	h.Set("X-Stb-Circuit", meta.Circuit)
}

func writeModelBytes(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func (s *Server) currentGateway() *gateway.Gateway {
	return s.modelGateway.Load()
}

func gatewayPath(r *http.Request) bool {
	p := r.URL.Path
	return strings.HasPrefix(p, "/v1/audio/") || strings.HasPrefix(p, "/v1/status") ||
		p == "/v1/chess" || strings.HasPrefix(p, "/v1/chess/")
}

// gatewayProtectedPath reports paths that must never be made auth-exempt via
// config. These are the fixed model routes and authenticated status endpoint.
func gatewayProtectedPath(r *http.Request) bool {
	p := r.URL.Path
	return p == "/v1/status" || p == "/v1/audio/transcriptions" ||
		p == "/v1/chess/maia/move" || p == "/v1/chess/stockfish/move"
}

func (s *Server) gatewayAuthError(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="router"`)
	if s.currentGateway() != nil && gatewayPath(r) {
		writeModelError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid API key", 0)
		return
	}
	http.Error(w, "unauthorized", http.StatusUnauthorized)
}

func (s *Server) handleGatewayNotFound(w http.ResponseWriter, r *http.Request) {
	if s.currentGateway() == nil {
		http.NotFound(w, r)
		return
	}
	writeModelError(w, http.StatusNotFound, gateway.KindInvalidRequest, "not found", 0)
}

func (s *Server) gatewayService(w http.ResponseWriter, r *http.Request, pick func(*gateway.Gateway) *gateway.Service) (*gateway.Service, bool) {
	g := s.currentGateway()
	if g == nil {
		writeModelError(w, http.StatusNotFound, gateway.KindInvalidRequest, "model gateway is not enabled", 0)
		return nil, false
	}
	svc := pick(g)
	if svc == nil {
		writeModelError(w, http.StatusNotFound, gateway.KindInvalidRequest, "model route is not configured", 0)
		return nil, false
	}
	return svc, true
}

func requirePost(w http.ResponseWriter, r *http.Request, svc *gateway.Service) bool {
	if r.Method == http.MethodPost {
		return true
	}
	setModelHeaders(w, svc, svc.Meta())
	w.Header().Set("Allow", http.MethodPost)
	writeModelError(w, http.StatusMethodNotAllowed, gateway.KindInvalidRequest, "method not allowed", 0)
	return false
}

func findModelLimit(cfg *config.Config, name string) *config.RateLimitRule {
	for i := range cfg.ModelGateway.Services {
		if cfg.ModelGateway.Services[i].Name == name {
			return cfg.ModelGateway.Services[i].RateLimit
		}
	}
	return nil
}

// applyGatewayRateLimit enforces global and per-model-service limits and
// writes the model error contract on rejection. It returns true to proceed.
func (s *Server) applyGatewayRateLimit(w http.ResponseWriter, r *http.Request, svc *gateway.Service) bool {
	lim := s.limiter.Load()
	if lim == nil {
		return true
	}
	cfg := s.cfgFor(r)
	keys := cfg.RateLimit.Keys
	if len(keys) == 0 {
		keys = []string{"ip", "tenant", "model"}
	}
	ip := clientIP(r, cfg)
	tenant := r.Header.Get("X-Tenant-ID")
	modelV := svc.ModelID()
	keyHash := apiKeyHash(r)

	reject := func(res ratelimit.Result) bool {
		s.metrics.Counter("router_rate_limited_total", 1)
		setModelHeaders(w, svc, svc.Meta())
		ra := res.RetryAfter
		if ra <= 0 {
			ra = time.Second
		}
		writeModelError(w, http.StatusTooManyRequests, gateway.KindRateLimited, "rate limit exceeded", ra)
		return false
	}
	buildKey := func(ruleKeys []string) string {
		kvs := make([]string, 0, len(ruleKeys))
		for _, k := range ruleKeys {
			switch k {
			case "ip":
				kvs = append(kvs, "ip:"+ip)
			case "tenant":
				kvs = append(kvs, "tenant:"+tenant)
			case "model":
				kvs = append(kvs, "model:"+modelV)
			case "key":
				kvs = append(kvs, "key:"+keyHash)
			}
		}
		return strings.Join(kvs, "\x1f")
	}
	if cfg.RateLimit.Enabled {
		res := lim.Allow("global", buildKey(keys))
		if !res.Allowed {
			return reject(res)
		}
	}
	if rule := findModelLimit(cfg, svc.Name()); rule != nil {
		rkeys := rule.Keys
		if len(rkeys) == 0 {
			rkeys = keys
		}
		res := lim.Allow("model:"+svc.Name(), buildKey(rkeys))
		if !res.Allowed {
			return reject(res)
		}
	}
	return true
}

// readLimitedBody reads up to max bytes and reports too_large when exceeded.
func readLimitedBody(w http.ResponseWriter, r *http.Request, svc *gateway.Service, max int64) ([]byte, bool) {
	if r.ContentLength > max {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusRequestEntityTooLarge, gateway.KindTooLarge, "request body too large", 0)
		return nil, false
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, max+1))
	if err != nil {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "error reading request body", 0)
		return nil, false
	}
	if int64(len(body)) > max {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusRequestEntityTooLarge, gateway.KindTooLarge, "request body too large", 0)
		return nil, false
	}
	return body, true
}

func decodeStrictJSON(body []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON values")
		}
		return err
	}
	return nil
}

func validLanguageTag(v string) bool {
	for i := 0; i < len(v); i++ {
		c := v[i]
		if !(c >= 'a' && c <= 'z') && !(c >= 'A' && c <= 'Z') && c != '-' && c != '_' {
			return false
		}
	}
	return true
}

func requireJSONContentType(w http.ResponseWriter, r *http.Request, svc *gateway.Service) bool {
	ct := strings.TrimSpace(r.Header.Get("Content-Type"))
	mt, _, err := mime.ParseMediaType(ct)
	if err != nil || !strings.EqualFold(mt, "application/json") {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusUnsupportedMediaType, gateway.KindInvalidRequest, "Content-Type must be application/json", 0)
		return false
	}
	return true
}

// validFEN enforces a bounded, structurally valid standard chess FEN:
// 6 space-separated fields, eight legal ranks, side to move, castling rights,
// en-passant square, and non-negative halfmove/fullmove counters.
func validFEN(fen string, maxLen int) bool {
	if fen == "" || len(fen) > maxLen || strings.TrimSpace(fen) != fen {
		return false
	}
	for i := 0; i < len(fen); i++ {
		if fen[i] < 0x20 || fen[i] > 0x7e {
			return false
		}
	}
	fields := strings.Split(fen, " ")
	if len(fields) != 6 {
		return false
	}
	ranks := strings.Split(fields[0], "/")
	if len(ranks) != 8 {
		return false
	}
	const pieces = "pnbrqkPNBRQK"
	for _, rank := range ranks {
		width := 0
		prevDigit := false
		for i := 0; i < len(rank); i++ {
			c := rank[i]
			switch {
			case c >= '1' && c <= '8':
				if prevDigit {
					return false
				}
				width += int(c - '0')
				prevDigit = true
			case strings.IndexByte(pieces, c) >= 0:
				width++
				prevDigit = false
			default:
				return false
			}
		}
		if width != 8 {
			return false
		}
	}
	if fields[1] != "w" && fields[1] != "b" {
		return false
	}
	if fields[2] != "-" {
		if len(fields[2]) > 4 {
			return false
		}
		var prev byte
		for i := 0; i < len(fields[2]); i++ {
			c := fields[2][i]
			if strings.IndexByte("KQkq", c) < 0 || c <= prev {
				return false
			}
			prev = c
		}
	}
	if fields[3] != "-" {
		if len(fields[3]) != 2 || fields[3][0] < 'a' || fields[3][0] > 'h' ||
			(fields[3][1] != '3' && fields[3][1] != '6') {
			return false
		}
	}
	for _, f := range []string{fields[4], fields[5]} {
		if f == "" || len(f) > 6 {
			return false
		}
		for i := 0; i < len(f); i++ {
			if f[i] < '0' || f[i] > '9' {
				return false
			}
		}
	}
	if fields[4][0] == '0' && len(fields[4]) > 1 {
		return false
	}
	if fields[5][0] == '0' {
		return false
	}
	return true
}

func (s *Server) handleGatewayAudio(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.gatewayService(w, r, func(g *gateway.Gateway) *gateway.Service { return g.ChessASR() })
	if !ok {
		return
	}
	if !requirePost(w, r, svc) {
		return
	}
	if !s.applyGatewayRateLimit(w, r, svc) {
		return
	}
	ct := strings.TrimSpace(r.Header.Get("Content-Type"))
	mt, params, err := mime.ParseMediaType(ct)
	if err != nil || !strings.EqualFold(mt, "multipart/form-data") {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusUnsupportedMediaType, gateway.KindInvalidRequest, "Content-Type must be multipart/form-data", 0)
		return
	}
	if params["boundary"] == "" {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "missing multipart boundary", 0)
		return
	}
	q := r.URL.Query()
	for k, vals := range q {
		if k != "language" && k != "response_format" {
			setModelHeaders(w, svc, svc.Meta())
			writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "unsupported query parameter", 0)
			return
		}
		if len(vals) > 1 {
			setModelHeaders(w, svc, svc.Meta())
			writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "duplicate query parameter", 0)
			return
		}
	}
	if lv := q.Get("language"); lv != "" {
		if len(lv) > 16 || !validLanguageTag(lv) {
			setModelHeaders(w, svc, svc.Meta())
			writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "invalid language", 0)
			return
		}
	}
	if rf := q.Get("response_format"); rf != "" && rf != "json" {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "unsupported response_format", 0)
		return
	}
	body, ok := readLimitedBody(w, r, svc, svc.MaxBodyBytes())
	if !ok {
		return
	}
	upstreamPath := "/v1/audio/transcriptions"
	fwd := url.Values{}
	for _, k := range []string{"language", "response_format"} {
		if v := q.Get(k); v != "" {
			fwd.Set(k, v)
		}
	}
	if enc := fwd.Encode(); enc != "" {
		upstreamPath += "?" + enc
	}
	resp, gerr, cerr := svc.Do(r.Context(), upstreamPath, ct, body, w.Header().Get("X-Request-Id"), 1<<20)
	if cerr != nil {
		return
	}
	if gerr != nil {
		setModelHeaders(w, svc, gerr.Meta)
		writeModelError(w, gerr.Status, gerr.Kind, gerr.Message, gerr.RetryAfter)
		return
	}
	var parsed struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(resp.Body, &parsed); err != nil || len(parsed.Text) > 2048 {
		setModelHeaders(w, svc, resp.Meta)
		writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
		return
	}
	out, _ := json.Marshal(map[string]string{"text": strings.TrimSpace(parsed.Text)})
	setModelHeaders(w, svc, resp.Meta)
	writeModelBytes(w, http.StatusOK, out)
}

type maiaRequest struct {
	Fen         string   `json:"fen"`
	Bot         string   `json:"bot"`
	Temperature *float64 `json:"temperature"`
	Seed        *int64   `json:"seed"`
}

func (s *Server) handleGatewayMaia(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.gatewayService(w, r, func(g *gateway.Gateway) *gateway.Service { return g.Maia() })
	if !ok {
		return
	}
	if !requirePost(w, r, svc) {
		return
	}
	if !s.applyGatewayRateLimit(w, r, svc) {
		return
	}
	if !requireJSONContentType(w, r, svc) {
		return
	}
	body, ok := readLimitedBody(w, r, svc, svc.MaxBodyBytes())
	if !ok {
		return
	}
	var req maiaRequest
	if err := decodeStrictJSON(body, &req); err != nil {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "invalid JSON body", 0)
		return
	}
	g := s.currentGateway()
	if !validFEN(req.Fen, g.MaxFenLength()) {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "invalid fen", 0)
		return
	}
	bot := req.Bot
	if bot == "" {
		bot = "chesstatic-800"
	}
	if !g.AllowsMaiaBot(bot) {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "bot is not allowed", 0)
		return
	}
	if req.Temperature != nil && (math.IsNaN(*req.Temperature) || math.IsInf(*req.Temperature, 0) || *req.Temperature < 0 || *req.Temperature > 5) {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "temperature out of range", 0)
		return
	}
	payload := map[string]any{"fen": req.Fen, "bot": bot}
	if req.Temperature != nil {
		payload["temperature"] = *req.Temperature
	}
	if req.Seed != nil {
		payload["seed"] = *req.Seed
	}
	upBody, _ := json.Marshal(payload)
	resp, gerr, cerr := svc.Do(r.Context(), "/move", "application/json", upBody, w.Header().Get("X-Request-Id"), 1<<20)
	if cerr != nil {
		return
	}
	if gerr != nil {
		setModelHeaders(w, svc, gerr.Meta)
		writeModelError(w, gerr.Status, gerr.Kind, gerr.Message, gerr.RetryAfter)
		return
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(resp.Body, &raw); err != nil {
		setModelHeaders(w, svc, resp.Meta)
		writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
		return
	}
	out := map[string]any{}
	var uci string
	if err := json.Unmarshal(raw["uci"], &uci); err != nil || uci == "" || len(uci) > 16 {
		setModelHeaders(w, svc, resp.Meta)
		writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
		return
	}
	out["uci"] = uci
	if v, ok := raw["san"]; ok {
		var san string
		if err := json.Unmarshal(v, &san); err != nil || len(san) > 32 {
			setModelHeaders(w, svc, resp.Meta)
			writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
			return
		}
		out["san"] = san
	}
	for _, k := range []string{"p", "winProb"} {
		if v, ok := raw[k]; ok {
			var f float64
			if err := json.Unmarshal(v, &f); err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				setModelHeaders(w, svc, resp.Meta)
				writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
				return
			}
			out[k] = f
		}
	}
	if v, ok := raw["bot"]; ok {
		var b string
		if err := json.Unmarshal(v, &b); err != nil || !g.AllowsMaiaBot(b) {
			setModelHeaders(w, svc, resp.Meta)
			writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
			return
		}
		out["bot"] = b
	}
	outBody, _ := json.Marshal(out)
	setModelHeaders(w, svc, resp.Meta)
	writeModelBytes(w, http.StatusOK, outBody)
}

type stockfishRequest struct {
	Fen        string `json:"fen"`
	Skill      *int   `json:"skill"`
	Elo        *int   `json:"elo"`
	Depth      *int   `json:"depth"`
	MovetimeMs *int   `json:"movetime_ms"`
	TimeoutMs  *int   `json:"timeout_ms"`
}

func (s *Server) handleGatewayStockfish(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.gatewayService(w, r, func(g *gateway.Gateway) *gateway.Service { return g.Stockfish() })
	if !ok {
		return
	}
	if !requirePost(w, r, svc) {
		return
	}
	if !s.applyGatewayRateLimit(w, r, svc) {
		return
	}
	if !requireJSONContentType(w, r, svc) {
		return
	}
	body, ok := readLimitedBody(w, r, svc, svc.MaxBodyBytes())
	if !ok {
		return
	}
	var req stockfishRequest
	if err := decodeStrictJSON(body, &req); err != nil {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "invalid JSON body", 0)
		return
	}
	g := s.currentGateway()
	if !validFEN(req.Fen, g.MaxFenLength()) {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "invalid fen", 0)
		return
	}
	if req.Skill != nil && (*req.Skill < 0 || *req.Skill > 20) {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "skill out of range", 0)
		return
	}
	if req.Elo != nil && (*req.Elo < 1320 || *req.Elo > 3190) {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "elo out of range", 0)
		return
	}
	if req.Depth != nil && (*req.Depth < 1 || *req.Depth > 20) {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "depth out of range", 0)
		return
	}
	if req.MovetimeMs != nil && (*req.MovetimeMs < 50 || *req.MovetimeMs > 2000) {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "movetime_ms out of range", 0)
		return
	}
	if req.TimeoutMs != nil && (*req.TimeoutMs < 50 || *req.TimeoutMs > 10000) {
		setModelHeaders(w, svc, svc.Meta())
		writeModelError(w, http.StatusBadRequest, gateway.KindInvalidRequest, "timeout_ms out of range", 0)
		return
	}
	payload := map[string]any{"fen": req.Fen}
	if req.Skill != nil {
		payload["skill"] = *req.Skill
	}
	if req.Elo != nil {
		payload["elo"] = *req.Elo
	}
	if req.Depth != nil {
		payload["depth"] = *req.Depth
	}
	if req.MovetimeMs != nil {
		payload["movetime_ms"] = *req.MovetimeMs
	}
	if req.TimeoutMs != nil {
		payload["timeout_ms"] = *req.TimeoutMs
	}
	upBody, _ := json.Marshal(payload)
	resp, gerr, cerr := svc.Do(r.Context(), "/move", "application/json", upBody, w.Header().Get("X-Request-Id"), 1<<20)
	if cerr != nil {
		return
	}
	if gerr != nil {
		setModelHeaders(w, svc, gerr.Meta)
		writeModelError(w, gerr.Status, gerr.Kind, gerr.Message, gerr.RetryAfter)
		return
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(resp.Body, &raw); err != nil {
		setModelHeaders(w, svc, resp.Meta)
		writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
		return
	}
	out := map[string]any{}
	var best string
	if err := json.Unmarshal(raw["bestmove"], &best); err != nil || best == "" || len(best) > 16 {
		setModelHeaders(w, svc, resp.Meta)
		writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
		return
	}
	out["bestmove"] = best
	out["uci"] = best
	if v, ok := raw["pv"]; ok {
		var pv []string
		if err := json.Unmarshal(v, &pv); err != nil || len(pv) > 64 {
			setModelHeaders(w, svc, resp.Meta)
			writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
			return
		}
		for _, m := range pv {
			if len(m) > 16 {
				setModelHeaders(w, svc, resp.Meta)
				writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
				return
			}
		}
		out["pv"] = pv
	}
	if v, ok := raw["scoreCp"]; ok {
		var n int64
		if err := json.Unmarshal(v, &n); err != nil {
			setModelHeaders(w, svc, resp.Meta)
			writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
			return
		}
		out["scoreCp"] = n
	}
	if v, ok := raw["mate"]; ok {
		if string(bytes.TrimSpace(v)) == "null" {
			out["mate"] = nil
		} else {
			var n int64
			if err := json.Unmarshal(v, &n); err != nil {
				setModelHeaders(w, svc, resp.Meta)
				writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
				return
			}
			out["mate"] = n
		}
	}
	for _, k := range []string{"depth", "nodes"} {
		if v, ok := raw[k]; ok {
			var n int64
			if err := json.Unmarshal(v, &n); err != nil {
				setModelHeaders(w, svc, resp.Meta)
				writeModelError(w, http.StatusServiceUnavailable, gateway.KindUnavailable, "invalid model response", 0)
				return
			}
			out[k] = n
		}
	}
	outBody, _ := json.Marshal(out)
	setModelHeaders(w, svc, resp.Meta)
	writeModelBytes(w, http.StatusOK, outBody)
}

func (s *Server) handleGatewayStatus(w http.ResponseWriter, r *http.Request) {
	g := s.currentGateway()
	if g == nil {
		writeModelError(w, http.StatusNotFound, gateway.KindInvalidRequest, "model gateway is not enabled", 0)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeModelError(w, http.StatusMethodNotAllowed, gateway.KindInvalidRequest, "method not allowed", 0)
		return
	}
	snap := g.Snapshot(Version)
	body, _ := json.Marshal(snap)
	w.Header().Set("X-Stb-Load", snap.Load)
	writeModelBytes(w, http.StatusOK, body)
}
