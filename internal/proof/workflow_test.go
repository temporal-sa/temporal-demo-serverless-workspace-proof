package proof_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
)

func setupProofWorkflowEnv(
	t *testing.T,
	k8sS3 proof.S3API,
	k8sDDB proof.DynamoDBAPI,
	lambdaS3 proof.S3API,
	lambdaDDB proof.DynamoDBAPI,
) (*testsuite.TestWorkflowEnvironment, func(activityName string) string) {
	t.Helper()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(proof.ProofWorkflow, workflow.RegisterOptions{Name: proof.WorkflowName})

	k8sAct := proof.NewStorageActivities(k8sS3, k8sDDB, "proof-bucket", "proof-table", proof.WorkerK8s)
	lambdaAct := proof.NewStorageActivities(lambdaS3, lambdaDDB, "proof-bucket", "proof-table", proof.WorkerLambda)

	env.RegisterActivityWithOptions(k8sAct.CheckStorage, activity.RegisterOptions{Name: proof.ActivityK8sStorage})
	env.RegisterActivityWithOptions(lambdaAct.CheckStorage, activity.RegisterOptions{Name: proof.ActivityLambdaStorage})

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

func TestProofWorkflow_AllStepsPassAcrossBothTaskQueues(t *testing.T) {
	sharedS3 := newFakeS3()
	sharedDDB := newFakeDynamoDB()

	env, getQueue := setupProofWorkflowEnv(t, sharedS3, sharedDDB, sharedS3, sharedDDB)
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
	if len(report.Steps) != 2 {
		t.Fatalf("len(report.Steps) = %d, want 2", len(report.Steps))
	}

	// Verify task queue routing.
	if got := getQueue(proof.ActivityK8sStorage); got != "proof-k8s" {
		t.Fatalf("%s task queue = %q, want proof-k8s", proof.ActivityK8sStorage, got)
	}
	if got := getQueue(proof.ActivityLambdaStorage); got != "proof-lambda" {
		t.Fatalf("%s task queue = %q, want proof-lambda", proof.ActivityLambdaStorage, got)
	}

	// Verify Step 1 (k8s-worker) and Step 2 (lambda-worker) results and markers.
	step1 := report.Steps[0]
	if step1.ID != proof.StepK8sStorage || step1.Worker != proof.WorkerK8s || !step1.Passed {
		t.Fatalf("unexpected step 1: %+v", step1)
	}
	if step1.Markers == nil || step1.Markers.S3 == nil || step1.Markers.DynamoDB == nil {
		t.Fatalf("step 1 missing markers: %+v", step1.Markers)
	}
	if step1.Markers.S3.Key != "proof/run-pass/k8s-worker.txt" || step1.Markers.DynamoDB.PK != "proof#run-pass#k8s-worker" {
		t.Fatalf("unexpected step 1 markers: %+v", step1.Markers)
	}

	step2 := report.Steps[1]
	if step2.ID != proof.StepLambdaStorage || step2.Worker != proof.WorkerLambda || !step2.Passed {
		t.Fatalf("unexpected step 2: %+v", step2)
	}
	if step2.Markers == nil || step2.Markers.S3 == nil || step2.Markers.DynamoDB == nil {
		t.Fatalf("step 2 missing markers: %+v", step2.Markers)
	}
	if step2.Markers.S3.Key != "proof/run-pass/lambda-worker.txt" || step2.Markers.DynamoDB.PK != "proof#run-pass#lambda-worker" {
		t.Fatalf("unexpected step 2 markers: %+v", step2.Markers)
	}

	// Verify live status query returns the completed report.
	val, err := env.QueryWorkflow(proof.QueryStatus)
	if err != nil {
		t.Fatalf("QueryWorkflow(%q) error = %v", proof.QueryStatus, err)
	}
	var queried proof.ProofReport
	if err := val.Get(&queried); err != nil {
		t.Fatalf("decode query result error = %v", err)
	}
	if !queried.Passed || len(queried.Steps) != 2 {
		t.Fatalf("queried report = %+v, want passed with 2 steps", queried)
	}
}

func TestProofWorkflow_IsolatesK8sStepFailureAndStillRunsLambdaStep(t *testing.T) {
	k8sS3 := newFakeS3()
	k8sS3.putErr = errors.New("k8s s3 access denied")
	k8sDDB := newFakeDynamoDB()

	lambdaS3 := newFakeS3()
	lambdaDDB := newFakeDynamoDB()

	env, _ := setupProofWorkflowEnv(t, k8sS3, k8sDDB, lambdaS3, lambdaDDB)
	env.ExecuteWorkflow(proof.ProofWorkflow, proof.ProofInput{
		RunID:           "run-k8s-fail",
		K8sTaskQueue:    "proof-k8s",
		LambdaTaskQueue: "proof-lambda",
	})

	if !env.IsWorkflowCompleted() {
		t.Fatal("expected workflow to complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow should capture step error instead of failing workflow: %v", err)
	}

	var report proof.ProofReport
	if err := env.GetWorkflowResult(&report); err != nil {
		t.Fatalf("GetWorkflowResult() error = %v", err)
	}

	if report.Passed {
		t.Fatal("report.Passed = true, want false when step 1 fails")
	}
	if len(report.Steps) != 2 {
		t.Fatalf("len(report.Steps) = %d, want 2", len(report.Steps))
	}

	if report.Steps[0].Passed {
		t.Fatal("step 1 should have failed")
	}
	if !strings.Contains(report.Steps[0].Error, "k8s s3 access denied") {
		t.Fatalf("step 1 error = %q, want substring 'k8s s3 access denied'", report.Steps[0].Error)
	}

	if !report.Steps[1].Passed {
		t.Fatalf("step 2 should still pass, got %+v", report.Steps[1])
	}
	if report.Steps[1].Markers == nil || report.Steps[1].Markers.S3 == nil || report.Steps[1].Markers.DynamoDB == nil {
		t.Fatalf("step 2 should still report markers, got %+v", report.Steps[1].Markers)
	}
}

func TestProofWorkflow_IsolatesLambdaStepFailureAndPreservesK8sMarkers(t *testing.T) {
	k8sS3 := newFakeS3()
	k8sDDB := newFakeDynamoDB()

	lambdaS3 := newFakeS3()
	lambdaDDB := newFakeDynamoDB()
	lambdaDDB.putErr = errors.New("lambda dynamodb throttled")

	env, _ := setupProofWorkflowEnv(t, k8sS3, k8sDDB, lambdaS3, lambdaDDB)
	env.ExecuteWorkflow(proof.ProofWorkflow, proof.ProofInput{
		RunID:           "run-lambda-fail",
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

	if report.Passed {
		t.Fatal("report.Passed = true, want false when step 2 fails")
	}
	if len(report.Steps) != 2 {
		t.Fatalf("len(report.Steps) = %d, want 2", len(report.Steps))
	}

	if !report.Steps[0].Passed || report.Steps[0].Markers == nil {
		t.Fatalf("step 1 should pass with markers, got %+v", report.Steps[0])
	}
	if report.Steps[1].Passed {
		t.Fatal("step 2 should have failed")
	}
	if !strings.Contains(report.Steps[1].Error, "lambda dynamodb throttled") {
		t.Fatalf("step 2 error = %q, want substring 'lambda dynamodb throttled'", report.Steps[1].Error)
	}
}
