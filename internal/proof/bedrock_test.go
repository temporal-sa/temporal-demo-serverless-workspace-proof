package proof_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	bedrocktypes "github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
)

type fakeBedrock struct {
	gotModelID string
	replyText  string
	emptyReply bool
	err        error
}

func (f *fakeBedrock) Converse(_ context.Context, params *bedrockruntime.ConverseInput, _ ...func(*bedrockruntime.Options)) (*bedrockruntime.ConverseOutput, error) {
	f.gotModelID = aws.ToString(params.ModelId)
	if f.err != nil {
		return nil, f.err
	}
	if f.emptyReply {
		return &bedrockruntime.ConverseOutput{
			Output: &bedrocktypes.ConverseOutputMemberMessage{
				Value: bedrocktypes.Message{
					Role:    bedrocktypes.ConversationRoleAssistant,
					Content: []bedrocktypes.ContentBlock{&bedrocktypes.ContentBlockMemberText{Value: "   "}},
				},
			},
		}, nil
	}
	reply := f.replyText
	if reply == "" {
		reply = "OK"
	}
	return &bedrockruntime.ConverseOutput{
		Output: &bedrocktypes.ConverseOutputMemberMessage{
			Value: bedrocktypes.Message{
				Role: bedrocktypes.ConversationRoleAssistant,
				Content: []bedrocktypes.ContentBlock{
					&bedrocktypes.ContentBlockMemberText{Value: reply},
				},
			},
		},
	}, nil
}

func TestBedrockCheck_SucceedsWithNonEmptyAssistantText(t *testing.T) {
	fake := &fakeBedrock{replyText: "OK"}
	act := proof.NewBedrockActivities(fake, "us.anthropic.claude-haiku-5-5")

	res, err := act.CheckBedrock(context.Background(), proof.BedrockCheckInput{RunID: "run-3"})
	if err != nil {
		t.Fatalf("CheckBedrock() error = %v", err)
	}
	if !res.Passed {
		t.Fatalf("Passed = false, want true")
	}
	if res.Worker != proof.WorkerLambda {
		t.Fatalf("Worker = %q, want %q", res.Worker, proof.WorkerLambda)
	}
	if fake.gotModelID != "us.anthropic.claude-haiku-5-5" {
		t.Fatalf("Converse ModelId = %q, want us.anthropic.claude-haiku-5-5", fake.gotModelID)
	}
	if res.Metadata["modelId"] != "us.anthropic.claude-haiku-5-5" {
		t.Fatalf("Metadata[modelId] = %q", res.Metadata["modelId"])
	}
	if res.Metadata["response"] != "OK" {
		t.Fatalf("Metadata[response] = %q, want OK", res.Metadata["response"])
	}
}

func TestBedrockCheck_ValidatesConfigAndResponses(t *testing.T) {
	t.Run("missing model id", func(t *testing.T) {
		act := proof.NewBedrockActivities(&fakeBedrock{}, "")
		_, err := act.CheckBedrock(context.Background(), proof.BedrockCheckInput{RunID: "run-1"})
		if err == nil || !strings.Contains(err.Error(), "BEDROCK_MODEL_ID") {
			t.Fatalf("expected BEDROCK_MODEL_ID error, got %v", err)
		}
	})

	t.Run("bedrock api error", func(t *testing.T) {
		fake := &fakeBedrock{err: errors.New("AccessDeniedException: model not authorized")}
		act := proof.NewBedrockActivities(fake, "us.anthropic.claude-haiku-5-5")
		_, err := act.CheckBedrock(context.Background(), proof.BedrockCheckInput{RunID: "run-1"})
		if err == nil || !strings.Contains(err.Error(), "AccessDeniedException") {
			t.Fatalf("expected AccessDeniedException error, got %v", err)
		}
	})

	t.Run("empty assistant response", func(t *testing.T) {
		fake := &fakeBedrock{emptyReply: true}
		act := proof.NewBedrockActivities(fake, "us.anthropic.claude-haiku-5-5")
		_, err := act.CheckBedrock(context.Background(), proof.BedrockCheckInput{RunID: "run-1"})
		if err == nil || !strings.Contains(err.Error(), "empty") {
			t.Fatalf("expected empty response error, got %v", err)
		}
	})
}
