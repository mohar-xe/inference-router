package provider

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"inference_router/internal/config"
)

func TestModelRewriteAndStreamFlag(t *testing.T) {
	var got map[string]any
	var gotCT string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotCT = r.Header.Get("Content-Type")
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &got)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"x"}`))
	}))
	defer srv.Close()

	b := NewBackend(Options{
		Name:        "test",
		BaseURL:     srv.URL,
		APIVersion:  "v1",
		Protocol:    config.ProtocolOpenAI,
		ModelPrefix: "pfx-",
		ModelMap:    []config.ModelMap{{From: "gpt-4", To: "custom-4"}},
		Timeout:     5 * time.Second,
	})
	body := []byte(`{"model":"gpt-4","messages":[]}`)
	res, err := b.Do(httptest.NewRequest("POST", "/", nil).Context(), EndpointChatCompletions, body, nil, 1<<20)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if res.StatusCode != 200 {
		t.Fatalf("status = %d", res.StatusCode)
	}
	if got["model"] != "pfx-custom-4" {
		t.Fatalf("model map + prefix rewrite failed: %v", got["model"])
	}
	if gotCT != "application/json" {
		t.Fatalf("content type = %q", gotCT)
	}
}

func TestModelPrefixOnly(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var m map[string]any
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &m)
		got = m["model"].(string)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	b := NewBackend(Options{Name: "t", BaseURL: srv.URL, Protocol: config.ProtocolOpenAI, ModelPrefix: "claude-"})
	_, err := b.Do(httptest.NewRequest("POST", "/", nil).Context(), EndpointChatCompletions, []byte(`{"model":"gpt-4"}`), nil, 1<<20)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if got != "claude-gpt-4" {
		t.Fatalf("prefix rewrite = %q", got)
	}
}

func TestStreamForcesStreamFlag(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &got)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {}"))
	}))
	defer srv.Close()

	b := NewBackend(Options{Name: "t", BaseURL: srv.URL, Protocol: config.ProtocolOpenAI})
	st, err := b.Stream(httptest.NewRequest("POST", "/", nil).Context(), EndpointChatCompletions, []byte(`{"model":"gpt-4"}`), nil)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Body.Close()
	if st.StatusCode != 200 {
		t.Fatalf("status = %d", st.StatusCode)
	}
	if got["stream"] != true {
		t.Fatalf("stream flag not forced: %v", got["stream"])
	}
}

func TestAnthropicAuthHeader(t *testing.T) {
	var gotKey, gotVer string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("x-api-key")
		gotVer = r.Header.Get("anthropic-version")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	b := NewBackend(Options{
		Name:       "t",
		BaseURL:    srv.URL,
		Protocol:   config.ProtocolAnthropic,
		APIVersion: "2023-06-01",
		APIKey:     "ant-key",
	})
	_, err := b.Do(httptest.NewRequest("POST", "/", nil).Context(), EndpointMessages, []byte(`{"model":"claude-3","messages":[]}`), nil, 1<<20)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if gotKey != "ant-key" {
		t.Fatalf("anthropic key = %q", gotKey)
	}
	if gotVer != "2023-06-01" {
		t.Fatalf("anthropic version = %q", gotVer)
	}
}

func TestHasStreamFlag(t *testing.T) {
	cases := []struct {
		body string
		want bool
	}{
		{`{"stream":true}`, true},
		{`{"stream": true, "x":1}`, true},
		{`{"stream":false}`, false},
		{`{"stream":"true"}`, false},
		{`{"messages":[{"stream":"content"}]}`, false},
		{`{"model":"x"}`, false},
	}
	for _, c := range cases {
		if got := hasStreamFlag([]byte(c.body)); got != c.want {
			t.Errorf("hasStreamFlag(%q) = %v, want %v", c.body, got, c.want)
		}
	}
}

func TestEndpointURLJoin(t *testing.T) {
	b := NewBackend(Options{Name: "t", BaseURL: "https://api.example.com/", APIVersion: "v1", Protocol: config.ProtocolOpenAI})
	u, err := b.endpointURL(EndpointChatCompletions)
	if err != nil {
		t.Fatalf("endpointURL: %v", err)
	}
	if u != "https://api.example.com/v1/chat/completions" {
		t.Fatalf("url = %q", u)
	}
}

func BenchmarkShapeBodyPassthrough(b *testing.B) {
	be := NewBackend(Options{BaseURL: "http://unused"})
	body := []byte(`{"model":"gpt-4","messages":[{"role":"user","content":"hi"}]}`)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := be.shapeBody("chat/completions", body, false); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkShapeBodyRewrite(b *testing.B) {
	be := NewBackend(Options{
		BaseURL:  "http://unused",
		ModelMap: []config.ModelMap{{From: "gpt-4", To: "gpt-4o"}},
	})
	body := []byte(`{"model":"gpt-4","messages":[{"role":"user","content":"hi"}]}`)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := be.shapeBody("chat/completions", body, false); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHasStreamFlag(b *testing.B) {
	body := []byte(`{"model":"gpt-4","stream":true,"messages":[]}`)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		hasStreamFlag(body)
	}
}
