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

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) Do(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestInternalRouteCheck_AuthenticatedHTTPSCallAndPayloadVerification(t *testing.T) {
	const token = "internal-secret-token-xyz"
	var gotAuth, gotPath, gotRunID string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		gotRunID = r.URL.Query().Get("runId")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"status":    "ok",
			"service":   "serverless-workspace-proof-web",
			"route":     "/internal/proof",
			"runId":     gotRunID,
			"timestamp": "2026-12-27T08:00:00Z",
		})
	}))
	defer srv.Close()

	// Include trailing slash to verify normalization.
	act := proof.NewInternalRouteActivities(srv.Client(), srv.URL+"/", token)
	res, err := act.CheckInternalRoute(context.Background(), proof.InternalRouteCheckInput{RunID: "run-internal-1"})
	if err != nil {
		t.Fatalf("CheckInternalRoute() error = %v", err)
	}
	if !res.Passed {
		t.Fatal("Passed = false, want true")
	}
	if res.Worker != proof.WorkerLambda {
		t.Fatalf("Worker = %q, want %q", res.Worker, proof.WorkerLambda)
	}
	if gotAuth != "Bearer "+token {
		t.Fatalf("Authorization = %q, want Bearer <token>", gotAuth)
	}
	if gotPath != "/internal/proof" {
		t.Fatalf("path = %q, want /internal/proof", gotPath)
	}
	if gotRunID != "run-internal-1" {
		t.Fatalf("runId query = %q, want run-internal-1", gotRunID)
	}
	if res.Metadata["url"] != srv.URL+"/internal/proof" {
		t.Fatalf("Metadata[url] = %q, want %q", res.Metadata["url"], srv.URL+"/internal/proof")
	}
	if res.Metadata["service"] != "serverless-workspace-proof-web" {
		t.Fatalf("Metadata[service] = %q", res.Metadata["service"])
	}
	// httptest.NewServer serves plain HTTP, so detail must report HTTP, not HTTPS.
	if !strings.Contains(res.Detail, "Authenticated HTTP call") {
		t.Fatalf("Detail = %q, want Authenticated HTTP call for http:// URL", res.Detail)
	}
	assertNoSecretInStepResult(t, res, token)
}

func TestInternalRouteCheck_ReportsHTTPSForHTTPSURL(t *testing.T) {
	const token = "internal-https-token"
	client := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		payload, _ := json.Marshal(map[string]string{
			"status":    "ok",
			"service":   "serverless-workspace-proof-web",
			"route":     "/internal/proof",
			"runId":     req.URL.Query().Get("runId"),
			"timestamp": "2026-12-27T08:00:00Z",
		})
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(string(payload))),
		}, nil
	})
	act := proof.NewInternalRouteActivities(client, "https://ws.internal.example", token)
	res, err := act.CheckInternalRoute(context.Background(), proof.InternalRouteCheckInput{RunID: "run-https"})
	if err != nil {
		t.Fatalf("CheckInternalRoute() error = %v", err)
	}
	if !strings.Contains(res.Detail, "Authenticated HTTPS call") {
		t.Fatalf("Detail = %q, want Authenticated HTTPS call for https:// URL", res.Detail)
	}
}

func TestInternalRouteCheck_DoesNotFollowRedirects(t *testing.T) {
	const token = "secret-bearer-token-no-redirect"
	var trapHits atomic.Int32
	trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		trapHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer trap.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, trap.URL+"/stolen", http.StatusFound)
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
			act := proof.NewInternalRouteActivities(tc.client, redirector.URL, token)
			_, err := act.CheckInternalRoute(context.Background(), proof.InternalRouteCheckInput{RunID: "run-redir"})
			if err == nil || !strings.Contains(err.Error(), "HTTP 302") {
				t.Fatalf("expected HTTP 302 error, got %v", err)
			}
			if trapHits.Load() != 0 {
				t.Fatalf("redirect target was called %d times; redirects must be disabled", trapHits.Load())
			}
		})
	}
}

func TestInternalRouteCheck_RedactsSecretStraddlingByte256(t *testing.T) {
	const token = "super-secret-internal-token-straddling-256-boundary"
	body := strings.Repeat("a", 245) + token + " suffix"
	client := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	})

	act := proof.NewInternalRouteActivities(client, "https://ws.internal.example", token)
	_, err := act.CheckInternalRoute(context.Background(), proof.InternalRouteCheckInput{RunID: "r1"})
	if err == nil {
		t.Fatal("expected error for HTTP 500")
	}
	assertRetryable(t, err)
	if strings.Contains(err.Error(), token) || strings.Contains(err.Error(), token[:12]) {
		t.Fatalf("error leaked secret prefix across 256-byte boundary: %v", err)
	}
}

func TestInternalRouteCheck_ValidatesConfigStatusPayloadAndSecretRedaction(t *testing.T) {
	const token = "super-secret-internal-token-never-leak"

	t.Run("missing FIELDKIT_INTERNAL_URL", func(t *testing.T) {
		act := proof.NewInternalRouteActivities(nil, "", token)
		_, err := act.CheckInternalRoute(context.Background(), proof.InternalRouteCheckInput{RunID: "r1"})
		if err == nil || !strings.Contains(err.Error(), "FIELDKIT_INTERNAL_URL") {
			t.Fatalf("expected FIELDKIT_INTERNAL_URL error, got %v", err)
		}
		assertNonRetryable(t, err)
		if strings.Contains(err.Error(), token) {
			t.Fatalf("error leaked secret token: %v", err)
		}
	})

	t.Run("missing INTERNAL_API_TOKEN", func(t *testing.T) {
		act := proof.NewInternalRouteActivities(nil, "https://ws.internal.example", "")
		_, err := act.CheckInternalRoute(context.Background(), proof.InternalRouteCheckInput{RunID: "r1"})
		if err == nil || !strings.Contains(err.Error(), "INTERNAL_API_TOKEN") {
			t.Fatalf("expected INTERNAL_API_TOKEN error, got %v", err)
		}
		assertNonRetryable(t, err)
	})

	t.Run("401 unauthorized redacts any echoed secret and is non-retryable", func(t *testing.T) {
		client := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusUnauthorized,
				Status:     "401 Unauthorized",
				Body:       io.NopCloser(strings.NewReader(`{"error":"bad token ` + token + `"}`)),
			}, nil
		})
		act := proof.NewInternalRouteActivities(client, "https://ws.internal.example", token)
		_, err := act.CheckInternalRoute(context.Background(), proof.InternalRouteCheckInput{RunID: "r1"})
		if err == nil || !strings.Contains(err.Error(), "401") {
			t.Fatalf("expected HTTP 401 error, got %v", err)
		}
		assertNonRetryable(t, err)
		if strings.Contains(err.Error(), token) {
			t.Fatalf("error leaked secret token: %v", err)
		}
	})

	t.Run("unexpected JSON payload fails verification", func(t *testing.T) {
		client := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"status":"degraded","service":"wrong","route":"/internal/proof"}`)),
			}, nil
		})
		act := proof.NewInternalRouteActivities(client, "https://ws.internal.example", token)
		_, err := act.CheckInternalRoute(context.Background(), proof.InternalRouteCheckInput{RunID: "r1"})
		if err == nil || !strings.Contains(err.Error(), "unexpected payload") {
			t.Fatalf("expected unexpected payload error, got %v", err)
		}
	})

	t.Run("transport error redacts token if present", func(t *testing.T) {
		client := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return nil, errors.New("dial tcp timeout for " + token)
		})
		act := proof.NewInternalRouteActivities(client, "https://ws.internal.example", token)
		_, err := act.CheckInternalRoute(context.Background(), proof.InternalRouteCheckInput{RunID: "r1"})
		if err == nil || !strings.Contains(err.Error(), "dial tcp timeout") {
			t.Fatalf("expected transport error, got %v", err)
		}
		if strings.Contains(err.Error(), token) {
			t.Fatalf("error leaked secret token: %v", err)
		}
	})
}

func assertNoSecretInStepResult(t *testing.T, res proof.StepResult, secret string) {
	t.Helper()
	if strings.Contains(res.Detail, secret) {
		t.Fatalf("Detail leaked secret")
	}
	if strings.Contains(res.Error, secret) {
		t.Fatalf("Error leaked secret")
	}
	for k, v := range res.Metadata {
		if strings.Contains(k, secret) || strings.Contains(v, secret) {
			t.Fatalf("Metadata[%q] leaked secret", k)
		}
	}
}
