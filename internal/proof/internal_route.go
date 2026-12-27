package proof

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
)

const (
	internalProofPath    = "/internal/proof"
	internalProofService = "serverless-workspace-proof-web"
	maxErrorReadBytes    = 4096
	maxErrorSnippetRunes = 256
)

// NewHTTPClient returns an *http.Client with redirects disabled so credentials
// such as Authorization and x-api-key are never forwarded across redirects and
// unexpected 3xx responses fail visibly.
func NewHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// HTTPDoer is the minimal subset of *http.Client used by HTTP-based proof activities.
type HTTPDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// InternalRouteActivities verifies authenticated HTTPS calls from Lambda to the web
// component's spec.internalRoutes endpoint.
type InternalRouteActivities struct {
	httpClient HTTPDoer
	baseURL    string
	token      string
}

// NewInternalRouteActivities constructs InternalRouteActivities from FIELDKIT_INTERNAL_URL
// and INTERNAL_API_TOKEN.
func NewInternalRouteActivities(httpClient HTTPDoer, baseURL, token string) *InternalRouteActivities {
	if httpClient == nil {
		httpClient = NewHTTPClient(15 * time.Second)
	}
	return &InternalRouteActivities{
		httpClient: httpClient,
		baseURL:    strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		token:      strings.TrimSpace(token),
	}
}

type internalProofPayload struct {
	Status    string `json:"status"`
	Service   string `json:"service"`
	Route     string `json:"route"`
	RunID     string `json:"runId"`
	Timestamp string `json:"timestamp"`
}

// CheckInternalRoute calls GET <FIELDKIT_INTERNAL_URL>/internal/proof with the bearer
// token and verifies HTTP 200 and the expected JSON payload.
func (a *InternalRouteActivities) CheckInternalRoute(ctx context.Context, input InternalRouteCheckInput) (StepResult, error) {
	if a.baseURL == "" {
		return StepResult{}, nonRetryableConfigError("FIELDKIT_INTERNAL_URL is not set")
	}
	if a.token == "" {
		return StepResult{}, nonRetryableConfigError("INTERNAL_API_TOKEN is not set")
	}

	endpoint := a.baseURL + internalProofPath
	reqURL := endpoint
	runID := strings.TrimSpace(input.RunID)
	if runID != "" {
		reqURL = endpoint + "?runId=" + url.QueryEscape(runID)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return StepResult{}, nonRetryableConfigError(fmt.Sprintf("build internal route request: %s", redactSecret(err.Error(), a.token)))
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("Accept", "application/json")

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return StepResult{}, fmt.Errorf("call %s: %s", endpoint, redactSecret(err.Error(), a.token))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		snippet := readSanitizedSnippet(resp.Body, a.token)
		msg := fmt.Sprintf("internal route %s returned HTTP %d", endpoint, resp.StatusCode)
		if snippet != "" {
			msg = fmt.Sprintf("%s: %s", msg, snippet)
		}
		return StepResult{}, httpStatusError(resp.StatusCode, msg)
	}

	var payload internalProofPayload
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&payload); err != nil {
		return StepResult{}, fmt.Errorf("decode internal route %s response: %s", endpoint, redactSecret(err.Error(), a.token))
	}
	if payload.Status != "ok" || payload.Service != internalProofService || payload.Route != internalProofPath {
		return StepResult{}, fmt.Errorf("internal route %s returned unexpected payload (status=%q service=%q route=%q)",
			endpoint, payload.Status, payload.Service, payload.Route)
	}
	if runID != "" && payload.RunID != runID {
		return StepResult{}, fmt.Errorf("internal route %s returned unexpected payload runId=%q, want %q",
			endpoint, payload.RunID, runID)
	}

	scheme := strings.ToUpper(req.URL.Scheme)
	if scheme == "" {
		scheme = "HTTP"
	}

	return StepResult{
		Worker: WorkerLambda,
		Passed: true,
		Detail: fmt.Sprintf("Authenticated %s call to %s succeeded (HTTP 200)", scheme, endpoint),
		Metadata: map[string]string{
			"url":     endpoint,
			"status":  "200",
			"service": payload.Service,
		},
	}, nil
}

func nonRetryableConfigError(msg string) error {
	return temporal.NewNonRetryableApplicationError(msg, "ConfigurationError", nil)
}

func httpStatusError(statusCode int, msg string) error {
	if statusCode >= 400 && statusCode < 500 &&
		statusCode != http.StatusRequestTimeout &&
		statusCode != http.StatusTooManyRequests {
		return temporal.NewNonRetryableApplicationError(msg, "HTTPClientError", nil)
	}
	return fmt.Errorf("%s", msg)
}

func redactSecret(s, secret string) string {
	if secret == "" {
		return s
	}
	return strings.ReplaceAll(s, secret, "[REDACTED]")
}

func readSanitizedSnippet(r io.Reader, secret string) string {
	data, err := io.ReadAll(io.LimitReader(r, maxErrorReadBytes))
	if err != nil {
		return ""
	}
	cleaned := strings.Join(strings.Fields(string(data)), " ")
	redacted := redactSecret(cleaned, secret)
	return truncatePreview(redacted, maxErrorSnippetRunes)
}
