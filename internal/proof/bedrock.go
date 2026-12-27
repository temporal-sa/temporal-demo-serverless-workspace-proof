package proof

import (
	"context"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	bedrocktypes "github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"
)

// BedrockAPI is the minimal subset of AWS SDK v2 *bedrockruntime.Client used for proof checks.
type BedrockAPI interface {
	Converse(ctx context.Context, params *bedrockruntime.ConverseInput, optFns ...func(*bedrockruntime.Options)) (*bedrockruntime.ConverseOutput, error)
}

// BedrockActivities implements Amazon Bedrock invocation proof checks on the Lambda worker.
type BedrockActivities struct {
	client  BedrockAPI
	modelID string
}

// NewBedrockActivities constructs BedrockActivities bound to the platform-injected model ID.
func NewBedrockActivities(client BedrockAPI, modelID string) *BedrockActivities {
	return &BedrockActivities{
		client:  client,
		modelID: strings.TrimSpace(modelID),
	}
}

// CheckBedrock invokes Amazon Bedrock Converse and verifies a non-empty assistant text response.
func (a *BedrockActivities) CheckBedrock(ctx context.Context, _ BedrockCheckInput) (StepResult, error) {
	if a.modelID == "" {
		return StepResult{}, nonRetryableConfigError("BEDROCK_MODEL_ID is not set")
	}
	if a.client == nil {
		return StepResult{}, nonRetryableConfigError("Bedrock client is not configured")
	}

	out, err := a.client.Converse(ctx, &bedrockruntime.ConverseInput{
		ModelId: aws.String(a.modelID),
		Messages: []bedrocktypes.Message{
			{
				Role: bedrocktypes.ConversationRoleUser,
				Content: []bedrocktypes.ContentBlock{
					&bedrocktypes.ContentBlockMemberText{Value: "Reply with OK."},
				},
			},
		},
		InferenceConfig: &bedrocktypes.InferenceConfiguration{
			MaxTokens: aws.Int32(16),
		},
	})
	if err != nil {
		return StepResult{}, fmt.Errorf("bedrock converse %s: %w", a.modelID, err)
	}

	text := extractBedrockText(out)
	if text == "" {
		return StepResult{}, fmt.Errorf("bedrock converse %s returned empty assistant response", a.modelID)
	}

	return StepResult{
		Worker: WorkerLambda,
		Passed: true,
		Detail: fmt.Sprintf("Bedrock model %s responded", a.modelID),
		Metadata: map[string]string{
			"modelId":  a.modelID,
			"response": truncatePreview(text, 80),
		},
	}, nil
}

func extractBedrockText(out *bedrockruntime.ConverseOutput) string {
	if out == nil || out.Output == nil {
		return ""
	}
	msg, ok := out.Output.(*bedrocktypes.ConverseOutputMemberMessage)
	if !ok {
		return ""
	}
	var parts []string
	for _, block := range msg.Value.Content {
		if tb, ok := block.(*bedrocktypes.ContentBlockMemberText); ok {
			if trimmed := strings.TrimSpace(tb.Value); trimmed != "" {
				parts = append(parts, trimmed)
			}
		}
	}
	return strings.TrimSpace(strings.Join(parts, " "))
}

func truncatePreview(s string, maxRunes int) string {
	cleaned := strings.Join(strings.Fields(s), " ")
	if maxRunes <= 0 {
		return cleaned
	}
	runes := []rune(cleaned)
	if len(runes) <= maxRunes {
		return cleaned
	}
	return string(runes[:maxRunes]) + "..."
}
