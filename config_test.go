package agentobs

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

type capturedRequest struct {
	path    string
	headers http.Header
	request *collectortrace.ExportTraceServiceRequest
}

func TestCLSExporterRequest(t *testing.T) {
	var mu sync.Mutex
	var captured []capturedRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			reader, err := gzip.NewReader(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			defer reader.Close()
			body = reader
		}
		raw, err := io.ReadAll(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		decoded := &collectortrace.ExportTraceServiceRequest{}
		if err := proto.Unmarshal(raw, decoded); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		captured = append(captured, capturedRequest{path: r.URL.Path, headers: r.Header.Clone(), request: decoded})
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	// Ambient credentials would take precedence over the secrets under test.
	clearEnvAliases(t)
	secretID, secretKey := "test-id", "test-key-value"
	handler, err := NewHandler(context.Background(), &Config{
		Endpoint:     server.URL,
		Insecure:     true,
		TopicID:      "abc-trace-topic",
		SecretID:     secretID,
		SecretKey:    secretKey,
		CrossRegion:  "ap-guangzhou",
		ServiceName:  "my-agent",
		Environment:  "test",
		Release:      "1.2.3",
		BatchTimeout: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := handler.StartTrace(context.Background(), WithInput("ping"))
	handler.EndTrace(ctx, "pong")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := handler.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(captured) == 0 {
		t.Fatal("no export request received")
	}
	got := captured[0]
	if got.path != "/v1/traces" {
		t.Errorf("path = %q", got.path)
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte(secretID+":"+secretKey))
	if got.headers.Get("Authorization") != wantAuth {
		t.Errorf("authorization header mismatch")
	}
	if got.headers.Get("topic_id") != "abc-trace-topic" {
		t.Errorf("topic_id = %q", got.headers.Get("topic_id"))
	}
	if got.headers.Get("x-cross-region") != "ap-guangzhou" {
		t.Errorf("x-cross-region = %q", got.headers.Get("x-cross-region"))
	}
	if got.headers.Get("Content-Encoding") != "gzip" || got.headers.Get("Content-Type") != "application/x-protobuf" {
		t.Errorf("encoding headers = %q / %q", got.headers.Get("Content-Encoding"), got.headers.Get("Content-Type"))
	}

	resourceSpans := got.request.GetResourceSpans()
	if len(resourceSpans) != 1 {
		t.Fatalf("resource spans = %d", len(resourceSpans))
	}
	resourceAttrs := map[string]string{}
	for _, kv := range resourceSpans[0].GetResource().GetAttributes() {
		resourceAttrs[kv.GetKey()] = kv.GetValue().GetStringValue()
	}
	if resourceAttrs["service.name"] != "my-agent" || resourceAttrs["service.version"] != "1.2.3" || resourceAttrs["deployment.environment.name"] != "test" {
		t.Errorf("resource attributes = %v", resourceAttrs)
	}
	scopeSpans := resourceSpans[0].GetScopeSpans()
	if len(scopeSpans) != 1 || scopeSpans[0].GetScope().GetName() != instrumentationName || len(scopeSpans[0].GetSpans()) != 1 {
		t.Fatalf("unexpected scope spans: %v", scopeSpans)
	}
	span := scopeSpans[0].GetSpans()[0]
	if span.GetName() != OperationEnterApplication {
		t.Errorf("span name = %q", span.GetName())
	}
	spanAttrs := map[string]string{}
	for _, kv := range span.GetAttributes() {
		spanAttrs[kv.GetKey()] = kv.GetValue().GetStringValue()
	}
	if spanAttrs[attrSpanKind] != SpanKindEntry || !strings.Contains(spanAttrs[attrOutputMessages], "pong") {
		t.Errorf("span attributes = %v", spanAttrs)
	}
}

func TestResolveCLSTransport(t *testing.T) {
	valid := func() *Config {
		return &Config{Region: "ap-guangzhou", TopicID: "topic-1", SecretID: "id", SecretKey: "key"}
	}
	t.Run("public endpoint", func(t *testing.T) {
		transport, err := resolveCLSTransport(valid())
		if err != nil {
			t.Fatal(err)
		}
		if transport.endpoint != "https://ap-guangzhou.cls.tencentcs.com/v1/traces" {
			t.Errorf("endpoint = %s", transport.endpoint)
		}
		if _, ok := transport.headers["x-cross-region"]; ok {
			t.Errorf("unexpected cross region header")
		}
	})
	t.Run("intranet endpoint", func(t *testing.T) {
		cfg := valid()
		cfg.Intranet = true
		transport, err := resolveCLSTransport(cfg)
		if err != nil || transport.endpoint != "https://ap-guangzhou.cls.tencentyun.com/v1/traces" {
			t.Errorf("endpoint = %v, err = %v", transport, err)
		}
	})
	t.Run("custom endpoint keeps path and drops query", func(t *testing.T) {
		cfg := valid()
		cfg.Endpoint = "https://proxy.example.com/custom/traces?x=1#frag"
		transport, err := resolveCLSTransport(cfg)
		if err != nil || transport.endpoint != "https://proxy.example.com/custom/traces" {
			t.Errorf("endpoint = %v, err = %v", transport, err)
		}
	})
	t.Run("environment fallback", func(t *testing.T) {
		clearEnvAliases(t)
		t.Setenv(EnvRegion, "ap-shanghai")
		t.Setenv(EnvTopicID, "env-topic")
		t.Setenv(EnvSecretID, "env-id")
		t.Setenv(EnvSecretKey, "env-key")
		transport, err := resolveCLSTransport(&Config{})
		if err != nil {
			t.Fatal(err)
		}
		if transport.endpoint != "https://ap-shanghai.cls.tencentcs.com/v1/traces" || transport.headers["topic_id"] != "env-topic" {
			t.Errorf("transport = %+v", transport.endpoint)
		}
		if transport.headers["Authorization"] != "Basic "+base64.StdEncoding.EncodeToString([]byte("env-id:env-key")) {
			t.Errorf("authorization mismatch")
		}
	})

	for name, mutate := range map[string]func(*Config){
		"missing region":        func(c *Config) { c.Region = "" },
		"invalid region":        func(c *Config) { c.Region = "evil.com/x" },
		"missing topic":         func(c *Config) { c.TopicID = "" },
		"invalid topic":         func(c *Config) { c.TopicID = "a\r\nb" },
		"missing secret key":    func(c *Config) { c.SecretKey = "" },
		"colon in secret id":    func(c *Config) { c.SecretID = "a:b" },
		"newline in secret key": func(c *Config) { c.SecretKey = "a\nb" },
		"space in api key":      func(c *Config) { c.APIKey = "a b" },
		"bad cross region":      func(c *Config) { c.CrossRegion = "x\r\ny" },
		"http without insecure": func(c *Config) { c.Endpoint = "http://localhost:4318" },
		"unsupported scheme":    func(c *Config) { c.Endpoint = "ftp://example.com" },
		"credentials in url":    func(c *Config) { c.Endpoint = "https://user:pass@example.com" },
		"missing host":          func(c *Config) { c.Endpoint = "https://" },
	} {
		t.Run(name, func(t *testing.T) {
			clearEnvAliases(t)
			cfg := valid()
			mutate(cfg)
			if _, err := resolveCLSTransport(cfg); err == nil {
				t.Errorf("expected error")
			}
		})
	}
}

func TestResolveCLSTransportAPIKey(t *testing.T) {
	t.Run("api key replaces basic auth", func(t *testing.T) {
		transport, err := resolveCLSTransport(&Config{Region: "ap-guangzhou", TopicID: "topic-1", APIKey: "test-api-key", SecretID: "id", SecretKey: "key"})
		if err != nil {
			t.Fatal(err)
		}
		if transport.headers["x-cls-apikey"] != "test-api-key" || transport.headers["topic_id"] != "topic-1" {
			t.Errorf("headers = %v", transport.headers)
		}
		if _, ok := transport.headers["Authorization"]; ok {
			t.Error("Authorization must not be sent with an API key")
		}
	})
	t.Run("environment fallback is trimmed and needs no secrets", func(t *testing.T) {
		clearEnvAliases(t)
		t.Setenv(EnvAPIKey, "  env-api-key\n")
		transport, err := resolveCLSTransport(&Config{Region: "ap-guangzhou", TopicID: "topic-1"})
		if err != nil || transport.headers["x-cls-apikey"] != "env-api-key" {
			t.Errorf("transport = %v, err = %v", transport, err)
		}
	})
	t.Run("config field wins over environment", func(t *testing.T) {
		clearEnvAliases(t)
		t.Setenv(EnvAPIKey, "env-api-key")
		transport, err := resolveCLSTransport(&Config{Region: "ap-guangzhou", TopicID: "topic-1", APIKey: "field-api-key"})
		if err != nil || transport.headers["x-cls-apikey"] != "field-api-key" {
			t.Errorf("transport = %v, err = %v", transport, err)
		}
	})
	t.Run("config secrets win over environment api key", func(t *testing.T) {
		clearEnvAliases(t)
		t.Setenv(EnvAPIKey, "env-api-key")
		transport, err := resolveCLSTransport(&Config{Region: "ap-guangzhou", TopicID: "topic-1", SecretID: "id", SecretKey: "key"})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := transport.headers["x-cls-apikey"]; ok {
			t.Errorf("ambient %s replaced configured secrets: %v", EnvAPIKey, transport.headers)
		}
		if transport.headers["Authorization"] != "Basic "+base64.StdEncoding.EncodeToString([]byte("id:key")) {
			t.Errorf("headers = %v", transport.headers)
		}
	})
	t.Run("environment api key wins over environment secrets", func(t *testing.T) {
		clearEnvAliases(t)
		t.Setenv(EnvAPIKey, "env-api-key")
		t.Setenv(EnvSecretID, "env-id")
		t.Setenv(EnvSecretKey, "env-key")
		transport, err := resolveCLSTransport(&Config{Region: "ap-guangzhou", TopicID: "topic-1"})
		if err != nil || transport.headers["x-cls-apikey"] != "env-api-key" {
			t.Errorf("transport = %v, err = %v", transport, err)
		}
		if _, ok := transport.headers["Authorization"]; ok {
			t.Error("Authorization must not be sent with an API key")
		}
	})
	t.Run("missing credentials mention the api key", func(t *testing.T) {
		clearEnvAliases(t)
		clearEnvConflictWarned()
		_, err := resolveCLSTransport(&Config{Region: "ap-guangzhou", TopicID: "topic-1"})
		if err == nil || !strings.Contains(err.Error(), EnvAPIKey) {
			t.Errorf("err = %v", err)
		}
	})
	t.Run("malformed key does not fall back or leak", func(t *testing.T) {
		_, err := resolveCLSTransport(&Config{Region: "ap-guangzhou", TopicID: "topic-1", APIKey: "leaky\nkey", SecretID: "id", SecretKey: "key"})
		if err == nil || strings.Contains(err.Error(), "leaky") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestCLSExporterAPIKeyRequest(t *testing.T) {
	var mu sync.Mutex
	var headers []http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		headers = append(headers, r.Header.Clone())
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	handler, err := NewHandler(context.Background(), &Config{
		Endpoint:     server.URL,
		Insecure:     true,
		TopicID:      "abc-trace-topic",
		APIKey:       "test-api-key",
		BatchTimeout: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := handler.StartTrace(context.Background(), WithInput("ping"))
	handler.EndTrace(ctx, "pong")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := handler.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(headers) == 0 {
		t.Fatal("no export request received")
	}
	got := headers[0]
	if got.Get("x-cls-apikey") != "test-api-key" || got.Get("topic_id") != "abc-trace-topic" {
		t.Errorf("headers = %v", got)
	}
	if got.Get("Authorization") != "" {
		t.Error("Authorization must not be sent with an API key")
	}
	if got.Get("Content-Encoding") != "gzip" || got.Get("Content-Type") != "application/x-protobuf" {
		t.Errorf("encoding headers = %q / %q", got.Get("Content-Encoding"), got.Get("Content-Type"))
	}
}

func TestPlainHTTPEndpointWarns(t *testing.T) {
	var buf bytes.Buffer
	prev := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(prev)

	cfg := &Config{TopicID: "topic-1", APIKey: "secret-api-key", Endpoint: "https://localhost:4318"}
	if _, err := resolveCLSTransport(cfg); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != 0 {
		t.Errorf("unexpected log for https: %q", buf.String())
	}
	cfg.Endpoint, cfg.Insecure = "http://localhost:4318", true
	if _, err := resolveCLSTransport(cfg); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); !strings.Contains(got, "unencrypted") || strings.Contains(got, "secret-api-key") {
		t.Errorf("log = %q", got)
	}
}

func TestNewHandlerValidation(t *testing.T) {
	if _, err := NewHandler(context.Background(), nil); err == nil {
		t.Error("nil config accepted")
	}
	if _, err := NewHandler(context.Background(), &Config{SampleRate: 1.5}); err == nil {
		t.Error("invalid sample rate accepted")
	}
	clearEnvAliases(t)
	if _, err := NewHandler(context.Background(), &Config{Region: "ap-guangzhou", SecretID: "a", SecretKey: "b"}); err == nil {
		t.Error("missing topic accepted")
	}
}

func TestErrorsDoNotLeakSecrets(t *testing.T) {
	cfg := &Config{Region: "ap-guangzhou", SecretID: "AKIDsecretvalue", SecretKey: "topsecretkey", TopicID: "bad topic"}
	clearEnvAliases(t)
	_, err := resolveCLSTransport(cfg)
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), "AKIDsecretvalue") || strings.Contains(err.Error(), "topsecretkey") || strings.Contains(err.Error(), "bad topic") {
		t.Errorf("error leaks configuration: %v", err)
	}
}

func TestSampling(t *testing.T) {
	env := newTestEnv(t, func(c *Config) { c.SampleRate = 0.000001 })
	kept := 0
	for i := 0; i < 50; i++ {
		ctx := env.handler.StartTrace(context.Background())
		env.handler.EndTrace(ctx, "")
	}
	kept = len(env.spans())
	if kept > 5 {
		t.Errorf("sampling kept %d of 50 traces", kept)
	}
}

// clearEnvAliases clears every environment variable the SDK reads so a test
// is hermetic regardless of the host environment.
func clearEnvAliases(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		EnvAgentObsAPIKey, EnvAgentObsSecretID, EnvAgentObsSecretKey, EnvAgentObsRegion, EnvAgentObsTopicID,
		EnvAPIKey, EnvSecretID, EnvSecretKey, EnvRegion, EnvTopicID,
	} {
		t.Setenv(k, "")
	}
}

func clearEnvConflictWarned() {
	envConflictMu.Lock()
	envConflictWarned = map[string]bool{}
	envConflictMu.Unlock()
}

func TestAgentObsEnvironmentVariables(t *testing.T) {
	t.Run("AGENTOBS_* alone configures API key, region and topic", func(t *testing.T) {
		clearEnvAliases(t)
		t.Setenv(EnvAgentObsRegion, "ap-shanghai")
		t.Setenv(EnvAgentObsTopicID, "agentobs-topic")
		t.Setenv(EnvAgentObsAPIKey, "  agentobs-key\n")
		transport, err := resolveCLSTransport(&Config{})
		if err != nil {
			t.Fatal(err)
		}
		if transport.endpoint != "https://ap-shanghai.cls.tencentcs.com/v1/traces" || transport.headers["topic_id"] != "agentobs-topic" {
			t.Errorf("transport = %+v", transport)
		}
		if transport.headers["x-cls-apikey"] != "agentobs-key" {
			t.Errorf("headers = %v", transport.headers)
		}
		if _, ok := transport.headers["Authorization"]; ok {
			t.Error("Authorization must not be sent with an API key")
		}
	})

	t.Run("AGENTOBS_SECRET_ID/KEY alone configure basic auth", func(t *testing.T) {
		clearEnvAliases(t)
		t.Setenv(EnvAgentObsRegion, "ap-guangzhou")
		t.Setenv(EnvAgentObsTopicID, "topic-1")
		t.Setenv(EnvAgentObsSecretID, "agentobs-id")
		t.Setenv(EnvAgentObsSecretKey, "agentobs-key")
		transport, err := resolveCLSTransport(&Config{})
		if err != nil {
			t.Fatal(err)
		}
		want := "Basic " + base64.StdEncoding.EncodeToString([]byte("agentobs-id:agentobs-key"))
		if transport.headers["Authorization"] != want {
			t.Errorf("authorization = %q, want %q", transport.headers["Authorization"], want)
		}
	})

	t.Run("legacy names still work when AGENTOBS_* is unset", func(t *testing.T) {
		clearEnvAliases(t)
		t.Setenv(EnvRegion, "ap-shanghai")
		t.Setenv(EnvTopicID, "legacy-topic")
		t.Setenv(EnvAPIKey, "legacy-key")
		transport, err := resolveCLSTransport(&Config{})
		if err != nil {
			t.Fatal(err)
		}
		if transport.headers["topic_id"] != "legacy-topic" || transport.headers["x-cls-apikey"] != "legacy-key" {
			t.Errorf("headers = %v", transport.headers)
		}
	})

	t.Run("AGENTOBS_* wins and logs the conflict once", func(t *testing.T) {
		clearEnvAliases(t)
		clearEnvConflictWarned()
		t.Setenv(EnvAgentObsRegion, "ap-guangzhou")
		t.Setenv(EnvRegion, "ap-shanghai")
		t.Setenv(EnvAgentObsTopicID, "agentobs-topic")
		t.Setenv(EnvTopicID, "legacy-topic")
		t.Setenv(EnvAgentObsAPIKey, "agentobs-key")
		t.Setenv(EnvAPIKey, "legacy-key")

		var buf bytes.Buffer
		prev := log.Writer()
		log.SetOutput(&buf)
		defer log.SetOutput(prev)

		for i := 0; i < 2; i++ {
			transport, err := resolveCLSTransport(&Config{})
			if err != nil {
				t.Fatal(err)
			}
			if transport.endpoint != "https://ap-guangzhou.cls.tencentcs.com/v1/traces" ||
				transport.headers["topic_id"] != "agentobs-topic" ||
				transport.headers["x-cls-apikey"] != "agentobs-key" {
				t.Errorf("transport = %+v, headers = %v", transport, transport.headers)
			}
		}
		out := buf.String()
		for _, name := range []string{EnvAgentObsRegion, EnvRegion, EnvAgentObsTopicID, EnvTopicID, EnvAgentObsAPIKey, EnvAPIKey} {
			if !strings.Contains(out, name) {
				t.Errorf("conflict log missing %s: %q", name, out)
			}
		}
		if strings.Count(out, "both "+EnvAgentObsAPIKey) != 1 {
			t.Errorf("conflict should be logged once per setting: %q", out)
		}
		if strings.Contains(out, "agentobs-key") || strings.Contains(out, "legacy-key") {
			t.Errorf("conflict log leaks values: %q", out)
		}
	})

	t.Run("blank AGENTOBS_* falls back to the legacy name without warning", func(t *testing.T) {
		clearEnvAliases(t)
		clearEnvConflictWarned()
		t.Setenv(EnvAgentObsRegion, "ap-guangzhou")
		t.Setenv(EnvAgentObsAPIKey, "   ")
		t.Setenv(EnvAPIKey, "legacy-key")
		t.Setenv(EnvTopicID, "legacy-topic")

		var buf bytes.Buffer
		prev := log.Writer()
		log.SetOutput(&buf)
		defer log.SetOutput(prev)

		transport, err := resolveCLSTransport(&Config{})
		if err != nil {
			t.Fatal(err)
		}
		if transport.headers["x-cls-apikey"] != "legacy-key" || transport.headers["topic_id"] != "legacy-topic" {
			t.Errorf("headers = %v", transport.headers)
		}
		if strings.Contains(buf.String(), "both ") {
			t.Errorf("blank AGENTOBS_* should not warn: %q", buf.String())
		}
	})

	t.Run("errors name both AGENTOBS_* and legacy variables", func(t *testing.T) {
		clearEnvAliases(t)
		cases := []struct {
			name string
			cfg  *Config
			want []string
		}{
			{"region", &Config{TopicID: "t", APIKey: "k"}, []string{EnvAgentObsRegion, EnvRegion}},
			{"topic", &Config{Region: "ap-guangzhou", APIKey: "k"}, []string{EnvAgentObsTopicID, EnvTopicID}},
			{"credentials", &Config{Region: "ap-guangzhou", TopicID: "t"}, []string{
				EnvAgentObsAPIKey, EnvAPIKey, EnvAgentObsSecretID, EnvSecretID, EnvAgentObsSecretKey, EnvSecretKey,
			}},
		}
		for _, tc := range cases {
			_, err := resolveCLSTransport(tc.cfg)
			if err == nil {
				t.Fatalf("%s: expected error", tc.name)
			}
			for _, name := range tc.want {
				if !strings.Contains(err.Error(), name) {
					t.Errorf("%s: error missing %s: %v", tc.name, name, err)
				}
			}
		}
	})
}
