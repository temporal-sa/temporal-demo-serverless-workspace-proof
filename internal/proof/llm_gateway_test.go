package proof_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
)

func TestLLMGatewayCheck_SendsAnthropicMessagesRequestAndVerifiesText(t *testing.T) {
	const apiKey = "sk-ant-platform-jwt-secret-999"

	var (
		gotMethod      string
		gotPath        string
		gotAPIKey      string
		gotVersion     string
		gotContentType string
		gotBody        struct {
			Model     string `json:"model"`
			MaxTokens int    `json:"max_tokens"`
			Messages  []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotAPIKey = r.Header.Get("x-api-key")
		gotVersion = r.Header.Get("anthropic-version")
		gotContentType = r.Header.Get("content-type")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    "msg_01proof",
			"type":  "message",
			"role":  "assistant",
			"model": "claude-haiku-5-5",
			"content": []map[string]string{
				{"type": "text", "text": "OK"},
			},
		})
	}))
	defer srv.Close()

	// Empty model should default to claude-haiku-5-5; trailing slash should be trimmed.
	act := proof.NewLLMGatewayActivities(srv.Client(), srv.URL+"/", apiKey, "")
	res, err := act.CheckLLMGateway(context.Background(), proof.LLMGatewayCheckInput{RunID: "run-5"})
	if err != nil {
		t.Fatalf("CheckLLMGateway() error = %v", err)
	}
	if !res.Passed {
		t.Fatal("Passed = false, want true")
	}
	if res.Worker != proof.WorkerLambda {
		t.Fatalf("Worker = %q, want %q", res.Worker, proof.WorkerLambda)
	}
	if gotMethod != http.MethodPost || gotPath != "/v1/messages" {
		t.Fatalf("request = %s %s, want POST /v1/messages", gotMethod, gotPath)
	}
	if gotAPIKey != apiKey {
		t.Fatalf("x-api-key = %q, want configured key", gotAPIKey)
	}
	if gotVersion != "2023-06-01" {
		t.Fatalf("anthropic-version = %q, want 2023-06-01", gotVersion)
	}
	if !strings.HasPrefix(gotContentType, "application/json") {
		t.Fatalf("content-type = %q, want application/json", gotContentType)
	}
	if gotBody.Model != "claude-haiku-5-5" {
		t.Fatalf("request model = %q, want claude-haiku-5-5", gotBody.Model)
	}
	if gotBody.MaxTokens != 16 {
		t.Fatalf("request max_tokens = %d, want 16", gotBody.MaxTokens)
	}
	if len(gotBody.Messages) != 1 || gotBody.Messages[0].Role != "user" || strings.TrimSpace(gotBody.Messages[0].Content) == "" {
		t.Fatalf("unexpected request messages: %+v", gotBody.Messages)
	}
	if res.Metadata["model"] != "claude-haiku-5-5" {
		t.Fatalf("Metadata[model] = %q", res.Metadata["model"])
	}
	if res.Metadata["response"] != "OK" {
		t.Fatalf("Metadata[response] = %q, want OK", res.Metadata["response"])
	}
	assertNoSecretInStepResult(t, res, apiKey)
}

func TestLLMGatewayCheck_ValidatesConfigErrorsAndRedactsAPIKey(t *testing.T) {
	const apiKey = "sk-ant-never-leak-this-key"

	t.Run("missing ANTHROPIC_BASE_URL", func(t *testing.T) {
		act := proof.NewLLMGatewayActivities(nil, "", apiKey, "claude-haiku-5-5")
		_, err := act.CheckLLMGateway(context.Background(), proof.LLMGatewayCheckInput{RunID: "r1"})
		if err == nil || !strings.Contains(err.Error(), "ANTHROPIC_BASE_URL") {
			t.Fatalf("expected ANTHROPIC_BASE_URL error, got %v", err)
		}
		assertNonRetryable(t, err)
		if strings.Contains(err.Error(), apiKey) {
			t.Fatalf("error leaked ANTHROPIC_API_KEY: %v", err)
		}
	})

	t.Run("missing ANTHROPIC_API_KEY", func(t *testing.T) {
		act := proof.NewLLMGatewayActivities(nil, "https://llm-gateway.internal.example", "", "claude-haiku-5-5")
		_, err := act.CheckLLMGateway(context.Background(), proof.LLMGatewayCheckInput{RunID: "r1"})
		if err == nil || !strings.Contains(err.Error(), "ANTHROPIC_API_KEY") {
			t.Fatalf("expected ANTHROPIC_API_KEY error, got %v", err)
		}
		assertNonRetryable(t, err)
	})

	t.Run("non-200 401 error redacts apiKey and is non-retryable", func(t *testing.T) {
		client := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusUnauthorized,
				Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"invalid key ` + apiKey + `"}}`)),
			}, nil
		})
		act := proof.NewLLMGatewayActivities(client, "https://llm-gateway.internal.example", apiKey, "claude-haiku-5-5")
		_, err := act.CheckLLMGateway(context.Background(), proof.LLMGatewayCheckInput{RunID: "r1"})
		if err == nil || !strings.Contains(err.Error(), "401") {
			t.Fatalf("expected HTTP 401 error, got %v", err)
		}
		assertNonRetryable(t, err)
		if strings.Contains(err.Error(), apiKey) {
			t.Fatalf("error leaked ANTHROPIC_API_KEY: %v", err)
		}
	})

	t.Run("503 error is retryable and redacts apiKey straddling byte 256", func(t *testing.T) {
		body := strings.Repeat("z", 245) + apiKey + " trailing"
		client := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		})
		act := proof.NewLLMGatewayActivities(client, "https://llm-gateway.internal.example", apiKey, "claude-haiku-5-5")
		_, err := act.CheckLLMGateway(context.Background(), proof.LLMGatewayCheckInput{RunID: "r1"})
		if err == nil || !strings.Contains(err.Error(), "503") {
			t.Fatalf("expected HTTP 503 error, got %v", err)
		}
		assertRetryable(t, err)
		if strings.Contains(err.Error(), apiKey) || strings.Contains(err.Error(), apiKey[:12]) {
			t.Fatalf("error leaked ANTHROPIC_API_KEY prefix across 256-byte boundary: %v", err)
		}
	})

	t.Run("empty text response fails", func(t *testing.T) {
		client := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_1","model":"claude-haiku-5-5","content":[{"type":"text","text":"   "}]}`)),
			}, nil
		})
		act := proof.NewLLMGatewayActivities(client, "https://llm-gateway.internal.example", apiKey, "claude-haiku-5-5")
		_, err := act.CheckLLMGateway(context.Background(), proof.LLMGatewayCheckInput{RunID: "r1"})
		if err == nil || !strings.Contains(err.Error(), "empty") {
			t.Fatalf("expected empty text error, got %v", err)
		}
	})

	t.Run("transport error redacts apiKey", func(t *testing.T) {
		client := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return nil, errors.New("connection refused for " + apiKey)
		})
		act := proof.NewLLMGatewayActivities(client, "https://llm-gateway.internal.example", apiKey, "claude-haiku-5-5")
		_, err := act.CheckLLMGateway(context.Background(), proof.LLMGatewayCheckInput{RunID: "r1"})
		if err == nil || !strings.Contains(err.Error(), "connection refused") {
			t.Fatalf("expected transport error, got %v", err)
		}
		if strings.Contains(err.Error(), apiKey) {
			t.Fatalf("error leaked ANTHROPIC_API_KEY: %v", err)
		}
	})
}

func TestLLMGatewayCheck_DoesNotFollowRedirects(t *testing.T) {
	const apiKey = "sk-ant-secret-no-redirect-leak"
	var trapHits atomic.Int32
	trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		trapHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer trap.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, trap.URL+"/steal-key", http.StatusFound)
	}))
	defer redirector.Close()

	clients := []struct {
		name   string
		client proof.HTTPDoer
	}{
		{name: "nil default client", client: nil},
		{name: "proof.NewHTTPClient", client: proof.NewHTTPClient(5 * time.Second)},
	}

	for _, tc := range clients {
		t.Run(tc.name, func(t *testing.T) {
			trapHits.Store(0)
			act := proof.NewLLMGatewayActivities(tc.client, redirector.URL, apiKey, "claude-haiku-5-5")
			_, err := act.CheckLLMGateway(context.Background(), proof.LLMGatewayCheckInput{RunID: "run-redir"})
			if err == nil || !strings.Contains(err.Error(), "HTTP 302") {
				t.Fatalf("expected HTTP 302 error, got %v", err)
			}
			if trapHits.Load() != 0 {
				t.Fatalf("redirect target was called %d times; redirects must be disabled to prevent x-api-key leak", trapHits.Load())
			}
		})
	}
}
