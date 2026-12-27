package proof_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
)

const (
	testInternalToken = "test-internal-bearer-secret"
	testAnthropicKey  = "test-anthropic-gateway-secret"
)

type workflowDeps struct {
	k8sS3          proof.S3API
	k8sDDB         proof.DynamoDBAPI
	lambdaS3       proof.S3API
	lambdaDDB      proof.DynamoDBAPI
	bedrock        proof.BedrockAPI
	internalHTTP   proof.HTTPDoer
	llmGatewayHTTP proof.HTTPDoer
}

func defaultWorkflowDeps() workflowDeps {
	sharedS3 := newFakeS3()
	sharedDDB := newFakeDynamoDB()

	internalHTTP := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Header.Get("Authorization") != "Bearer "+testInternalToken {
			return &http.Response{
				StatusCode: http.StatusUnauthorized,
				Body:       io.NopCloser(strings.NewReader(`{"error":"unauthorized"}`)),
			}, nil
		}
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

	llmHTTP := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Header.Get("x-api-key") != testAnthropicKey {
			return &http.Response{
				StatusCode: http.StatusUnauthorized,
				Body:       io.NopCloser(strings.NewReader(`{"error":"invalid api key"}`)),
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_wf","model":"claude-haiku-5-5","content":[{"type":"text","text":"OK"}]}`)),
		}, nil
	})

	return workflowDeps{
		k8sS3:          sharedS3,
		k8sDDB:         sharedDDB,
		lambdaS3:       sharedS3,
		lambdaDDB:      sharedDDB,
		bedrock:        &fakeBedrock{replyText: "OK"},
		internalHTTP:   internalHTTP,
		llmGatewayHTTP: llmHTTP,
	}
}

func setupProofWorkflowEnv(t *testing.T, deps workflowDeps) (*testsuite.TestWorkflowEnvironment, func(activityName string) string) {
	t.Helper()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(proof.ProofWorkflow, workflow.RegisterOptions{Name: proof.WorkflowName})

	k8sAct := proof.NewStorageActivities(deps.k8sS3, deps.k8sDDB, "proof-bucket", "proof-table", proof.WorkerK8s)
	lambdaAct := proof.NewStorageActivities(deps.lambdaS3, deps.lambdaDDB, "proof-bucket", "proof-table", proof.WorkerLambda)
	bedrockAct := proof.NewBedrockActivities(deps.bedrock, "us.anthropic.claude-haiku-5-5")
	internalAct := proof.NewInternalRouteActivities(deps.internalHTTP, "https://proof.internal.test.tmprl-demo.cloud", testInternalToken)
	llmAct := proof.NewLLMGatewayActivities(deps.llmGatewayHTTP, "https://llm-gateway.internal.test.tmprl-demo.cloud", testAnthropicKey, "claude-haiku-5-5")

	env.RegisterActivityWithOptions(k8sAct.CheckStorage, activity.RegisterOptions{Name: proof.ActivityK8sStorage})
	env.RegisterActivityWithOptions(lambdaAct.CheckStorage, activity.RegisterOptions{Name: proof.ActivityLambdaStorage})
	env.RegisterActivityWithOptions(bedrockAct.CheckBedrock, activity.RegisterOptions{Name: proof.ActivityBedrock})
	env.RegisterActivityWithOptions(internalAct.CheckInternalRoute, activity.RegisterOptions{Name: proof.ActivityInternalRoute})
	env.RegisterActivityWithOptions(llmAct.CheckLLMGateway, activity.RegisterOptions{Name: proof.ActivityLLMGateway})

	var mu sync.Mutex
	activityQueues := make(map[string]string)
	env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
		mu.Lock()
		defer mu.Unlock()
		activityQueues[info.ActivityType.Name] = info.TaskQueue
	})

	getQueue := func(activityName string) string {
		mu.Lock()
		defer mu.Unlock()
		return activityQueues[activityName]
	}

	return env, getQueue
}

func TestProofWorkflow_AllFiveStepsPassAcrossBothTaskQueues(t *testing.T) {
	env, getQueue := setupProofWorkflowEnv(t, defaultWorkflowDeps())
	env.ExecuteWorkflow(proof.ProofWorkflow, proof.ProofInput{
		RunID:           "run-pass",
		K8sTaskQueue:    "proof-k8s",
		LambdaTaskQueue: "proof-lambda",
	})

	if !env.IsWorkflowCompleted() {
		t.Fatal("expected workflow to complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("unexpected workflow error: %v", err)
	}

	var report proof.ProofReport
	if err := env.GetWorkflowResult(&report); err != nil {
		t.Fatalf("GetWorkflowResult() error = %v", err)
	}

	if !report.Passed {
		t.Fatalf("report.Passed = false, want true; steps = %+v", report.Steps)
	}
	if report.RunID != "run-pass" {
		t.Fatalf("report.RunID = %q, want run-pass", report.RunID)
	}
	if len(report.Steps) != proof.TotalSteps {
		t.Fatalf("len(report.Steps) = %d, want %d", len(report.Steps), proof.TotalSteps)
	}

	// Verify task queue routing across all 5 activities.
	wantQueues := map[string]string{
		proof.ActivityK8sStorage:    "proof-k8s",
		proof.ActivityLambdaStorage: "proof-lambda",
		proof.ActivityBedrock:       "proof-lambda",
		proof.ActivityInternalRoute: "proof-lambda",
		proof.ActivityLLMGateway:    "proof-lambda",
	}
	for actName, wantQueue := range wantQueues {
		if got := getQueue(actName); got != wantQueue {
			t.Fatalf("%s task queue = %q, want %q", actName, got, wantQueue)
		}
	}

	wantOrder := []struct {
		id     string
		worker string
	}{
		{proof.StepK8sStorage, proof.WorkerK8s},
		{proof.StepLambdaStorage, proof.WorkerLambda},
		{proof.StepBedrock, proof.WorkerLambda},
		{proof.StepInternalRoute, proof.WorkerLambda},
		{proof.StepLLMGateway, proof.WorkerLambda},
	}
	for i, want := range wantOrder {
		step := report.Steps[i]
		if step.ID != want.id || step.Worker != want.worker || !step.Passed {
			t.Fatalf("step %d = %+v, want id=%s worker=%s passed=true", i+1, step, want.id, want.worker)
		}
		assertNoSecretInStepResult(t, step, testInternalToken)
		assertNoSecretInStepResult(t, step, testAnthropicKey)
	}

	// Verify persisted storage markers for Steps 1 and 2.
	step1 := report.Steps[0]
	if step1.Markers == nil || step1.Markers.S3 == nil || step1.Markers.DynamoDB == nil {
		t.Fatalf("step 1 missing markers: %+v", step1.Markers)
	}
	if step1.Markers.S3.Key != "proof/run-pass/k8s-worker.txt" || step1.Markers.DynamoDB.PK != "proof#run-pass#k8s-worker" {
		t.Fatalf("unexpected step 1 markers: %+v", step1.Markers)
	}

	step2 := report.Steps[1]
	if step2.Markers == nil || step2.Markers.S3 == nil || step2.Markers.DynamoDB == nil {
		t.Fatalf("step 2 missing markers: %+v", step2.Markers)
	}
	if step2.Markers.S3.Key != "proof/run-pass/lambda-worker.txt" || step2.Markers.DynamoDB.PK != "proof#run-pass#lambda-worker" {
		t.Fatalf("unexpected step 2 markers: %+v", step2.Markers)
	}

	// Verify live status query returns the completed 5-step report.
	val, err := env.QueryWorkflow(proof.QueryStatus)
	if err != nil {
		t.Fatalf("QueryWorkflow(%q) error = %v", proof.QueryStatus, err)
	}
	var queried proof.ProofReport
	if err := val.Get(&queried); err != nil {
		t.Fatalf("decode query result error = %v", err)
	}
	if !queried.Passed || len(queried.Steps) != 5 {
		t.Fatalf("queried report = %+v, want passed with 5 steps", queried)
	}
}

func TestProofWorkflow_IsolatesEachSingleStepFailure(t *testing.T) {
	cases := []struct {
		name        string
		failStepIdx int
		failStepID  string
		wantErrSub  string
		mutateDeps  func(d *workflowDeps)
	}{
		{
			name:        "step 1 k8s storage failure",
			failStepIdx: 0,
			failStepID:  proof.StepK8sStorage,
			wantErrSub:  "k8s s3 access denied",
			mutateDeps: func(d *workflowDeps) {
				s3Fake := newFakeS3()
				s3Fake.putErr = errors.New("k8s s3 access denied")
				d.k8sS3 = s3Fake
				d.k8sDDB = newFakeDynamoDB()
			},
		},
		{
			name:        "step 2 lambda storage failure",
			failStepIdx: 1,
			failStepID:  proof.StepLambdaStorage,
			wantErrSub:  "lambda dynamodb throttled",
			mutateDeps: func(d *workflowDeps) {
				ddbFake := newFakeDynamoDB()
				ddbFake.putErr = errors.New("lambda dynamodb throttled")
				d.lambdaS3 = newFakeS3()
				d.lambdaDDB = ddbFake
			},
		},
		{
			name:        "step 3 bedrock failure",
			failStepIdx: 2,
			failStepID:  proof.StepBedrock,
			wantErrSub:  "bedrock model access denied",
			mutateDeps: func(d *workflowDeps) {
				d.bedrock = &fakeBedrock{err: errors.New("bedrock model access denied")}
			},
		},
		{
			name:        "step 4 internal route failure",
			failStepIdx: 3,
			failStepID:  proof.StepInternalRoute,
			wantErrSub:  "HTTP 401",
			mutateDeps: func(d *workflowDeps) {
				d.internalHTTP = roundTripFunc(func(_ *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusUnauthorized,
						Body:       io.NopCloser(strings.NewReader(`{"error":"unauthorized ` + testInternalToken + `"}`)),
					}, nil
				})
			},
		},
		{
			name:        "step 5 llm gateway failure",
			failStepIdx: 4,
			failStepID:  proof.StepLLMGateway,
			wantErrSub:  "HTTP 502",
			mutateDeps: func(d *workflowDeps) {
				d.llmGatewayHTTP = roundTripFunc(func(_ *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusBadGateway,
						Body:       io.NopCloser(strings.NewReader(`upstream gateway error ` + testAnthropicKey)),
					}, nil
				})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			deps := defaultWorkflowDeps()
			tc.mutateDeps(&deps)

			env, _ := setupProofWorkflowEnv(t, deps)
			env.ExecuteWorkflow(proof.ProofWorkflow, proof.ProofInput{
				RunID:           "run-fail-" + tc.failStepID,
				K8sTaskQueue:    "proof-k8s",
				LambdaTaskQueue: "proof-lambda",
			})

			if !env.IsWorkflowCompleted() {
				t.Fatal("expected workflow to complete")
			}
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow should isolate step failure instead of failing workflow: %v", err)
			}

			var report proof.ProofReport
			if err := env.GetWorkflowResult(&report); err != nil {
				t.Fatalf("GetWorkflowResult() error = %v", err)
			}
			if report.Passed {
				t.Fatalf("report.Passed = true, want false when %s fails", tc.failStepID)
			}
			if len(report.Steps) != 5 {
				t.Fatalf("len(report.Steps) = %d, want 5", len(report.Steps))
			}

			for i, step := range report.Steps {
				assertNoSecretInStepResult(t, step, testInternalToken)
				assertNoSecretInStepResult(t, step, testAnthropicKey)

				if i == tc.failStepIdx {
					if step.ID != tc.failStepID {
						t.Fatalf("step %d ID = %q, want %q", i, step.ID, tc.failStepID)
					}
					if step.Passed {
						t.Fatalf("step %s should have failed", tc.failStepID)
					}
					if !strings.Contains(step.Error, tc.wantErrSub) {
						t.Fatalf("step %s error = %q, want substring %q", tc.failStepID, step.Error, tc.wantErrSub)
					}
				} else if !step.Passed {
					t.Fatalf("unrelated step %s failed unexpectedly: %+v", step.ID, step)
				}
			}
		})
	}
}

func TestProofWorkflow_RetriesTransientFailureAndFailsFastOnNonRetryable(t *testing.T) {
	t.Run("transient 503 retries once and succeeds", func(t *testing.T) {
		var attempts atomic.Int32
		deps := defaultWorkflowDeps()
		deps.llmGatewayHTTP = roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			if attempts.Add(1) == 1 {
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Body:       io.NopCloser(strings.NewReader("temporary gateway blip")),
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_retry","model":"claude-haiku-5-5","content":[{"type":"text","text":"OK"}]}`)),
			}, nil
		})

		env, _ := setupProofWorkflowEnv(t, deps)
		env.ExecuteWorkflow(proof.ProofWorkflow, proof.ProofInput{
			RunID:           "run-retry-ok",
			K8sTaskQueue:    "proof-k8s",
			LambdaTaskQueue: "proof-lambda",
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("unexpected workflow error: %v", err)
		}
		var report proof.ProofReport
		if err := env.GetWorkflowResult(&report); err != nil {
			t.Fatalf("GetWorkflowResult() error = %v", err)
		}
		if !report.Passed {
			t.Fatalf("expected report.Passed=true after transient retry, steps=%+v", report.Steps)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("LLM Gateway attempts = %d, want 2", got)
		}
	})

	t.Run("deterministic 401 fails fast on attempt 1", func(t *testing.T) {
		var attempts atomic.Int32
		deps := defaultWorkflowDeps()
		deps.internalHTTP = roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			attempts.Add(1)
			return &http.Response{
				StatusCode: http.StatusUnauthorized,
				Body:       io.NopCloser(strings.NewReader(`{"error":"unauthorized"}`)),
			}, nil
		})

		env, _ := setupProofWorkflowEnv(t, deps)
		env.ExecuteWorkflow(proof.ProofWorkflow, proof.ProofInput{
			RunID:           "run-401-fast",
			K8sTaskQueue:    "proof-k8s",
			LambdaTaskQueue: "proof-lambda",
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("unexpected workflow error: %v", err)
		}
		var report proof.ProofReport
		if err := env.GetWorkflowResult(&report); err != nil {
			t.Fatalf("GetWorkflowResult() error = %v", err)
		}
		if report.Passed {
			t.Fatal("expected report.Passed=false for 401")
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("Internal route attempts = %d, want 1 (non-retryable 401)", got)
		}
		if !strings.Contains(report.Steps[3].Error, "HTTP 401") {
			t.Fatalf("step 4 error = %q, want HTTP 401", report.Steps[3].Error)
		}
	})
}
