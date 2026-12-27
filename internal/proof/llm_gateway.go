package proof

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
)

const (
	anthropicMessagesPath = "/v1/messages"
	anthropicAPIVersion   = "2023-06-01"
	llmGatewayMaxTokens   = 16
)

// LLMGatewayActivities verifies calls from Lambda to the platform LLM Gateway
// using ANTHROPIC_BASE_URL, ANTHROPIC_API_KEY, and LLM_GATEWAY_MODEL.
type LLMGatewayActivities struct {
	httpClient HTTPDoer
	baseURL    string
	apiKey     string
	model      string
}

// NewLLMGatewayActivities constructs LLMGatewayActivities from platform-injected
// LLM Gateway environment variables.
func NewLLMGatewayActivities(httpClient HTTPDoer, baseURL, apiKey, model string) *LLMGatewayActivities {
	if httpClient == nil {
		httpClient = NewHTTPClient(20 * time.Second)
	}
	trimmedModel := strings.TrimSpace(model)
	if trimmedModel == "" {
		trimmedModel = config.DefaultLLMGatewayModel
	}
	return &LLMGatewayActivities{
		httpClient: httpClient,
		baseURL:    strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		apiKey:     strings.TrimSpace(apiKey),
		model:      trimmedModel,
	}
}

type anthropicMessageRequest struct {
	Model     string             `json:"model"`
	MaxTokens int                `json:"max_tokens"`
	Messages  []anthropicMessage `json:"messages"`
}

type anthropicMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type anthropicMessageResponse struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
}

// CheckLLMGateway sends a minimal Anthropic Messages API request to the platform LLM Gateway
// and verifies HTTP 200 with a non-empty text response.
func (a *LLMGatewayActivities) CheckLLMGateway(ctx context.Context, _ LLMGatewayCheckInput) (StepResult, error) {
	if a.baseURL == "" {
		return StepResult{}, nonRetryableConfigError("ANTHROPIC_BASE_URL is not set")
	}
	if a.apiKey == "" {
		return StepResult{}, nonRetryableConfigError("ANTHROPIC_API_KEY is not set")
	}

	endpoint := a.baseURL + anthropicMessagesPath
	payload, err := json.Marshal(anthropicMessageRequest{
		Model:     a.model,
		MaxTokens: llmGatewayMaxTokens,
		Messages: []anthropicMessage{
			{Role: "user", Content: "Reply with OK."},
		},
	})
	if err != nil {
		return StepResult{}, nonRetryableConfigError(fmt.Sprintf("marshal LLM Gateway request: %v", err))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return StepResult{}, nonRetryableConfigError(fmt.Sprintf("build LLM Gateway request: %s", redactSecret(err.Error(), a.apiKey)))
	}
	req.Header.Set("x-api-key", a.apiKey)
	req.Header.Set("anthropic-version", anthropicAPIVersion)
	req.Header.Set("content-type", "application/json")

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return StepResult{}, fmt.Errorf("call %s: %s", endpoint, redactSecret(err.Error(), a.apiKey))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		snippet := readSanitizedSnippet(resp.Body, a.apiKey)
		msg := fmt.Sprintf("LLM Gateway %s returned HTTP %d", endpoint, resp.StatusCode)
		if snippet != "" {
			msg = fmt.Sprintf("%s: %s", msg, snippet)
		}
		return StepResult{}, httpStatusError(resp.StatusCode, msg)
	}

	var parsed anthropicMessageResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&parsed); err != nil {
		return StepResult{}, fmt.Errorf("decode LLM Gateway %s response: %s", endpoint, redactSecret(err.Error(), a.apiKey))
	}

	var textParts []string
	for _, block := range parsed.Content {
		if block.Type == "text" {
			if trimmed := strings.TrimSpace(block.Text); trimmed != "" {
				textParts = append(textParts, trimmed)
			}
		}
	}
	text := strings.TrimSpace(strings.Join(textParts, " "))
	if text == "" {
		return StepResult{}, fmt.Errorf("LLM Gateway %s returned empty text response", endpoint)
	}

	respModel := strings.TrimSpace(parsed.Model)
	if respModel == "" {
		respModel = a.model
	}

	meta := map[string]string{
		"baseUrl":  a.baseURL,
		"model":    respModel,
		"response": truncatePreview(text, 80),
	}
	if id := strings.TrimSpace(parsed.ID); id != "" {
		meta["messageId"] = id
	}

	return StepResult{
		Worker:   WorkerLambda,
		Passed:   true,
		Detail:   fmt.Sprintf("LLM Gateway (%s) responded via %s", respModel, a.baseURL),
		Metadata: meta,
	}, nil
}
