package proof

import (
	"errors"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
)

const (
	// k8sScheduleToClose allows Crashable "Stop workers" to pause Step 1 cleanly
	// and resume once "Start workers" restarts the Kubernetes worker.
	k8sScheduleToClose    = 5 * time.Minute
	lambdaScheduleToClose = 2 * time.Minute
	stepStartToClose      = 30 * time.Second
)

type stepSpec struct {
	ID              string
	Name            string
	Worker          string
	ActivityName    string
	TaskQueue       string
	ScheduleToClose time.Duration
	StartToClose    time.Duration
	Input           any
}

// ProofWorkflow orchestrates proof checks across both the Kubernetes worker and
// the AWS Lambda Serverless Component worker, isolating per-step failures so
// every step executes and reports structured pass/fail results.
func ProofWorkflow(ctx workflow.Context, input ProofInput) (ProofReport, error) {
	info := workflow.GetInfo(ctx)
	runID := strings.TrimSpace(input.RunID)
	if runID == "" {
		runID = info.WorkflowExecution.ID
	}
	k8sQueue := strings.TrimSpace(input.K8sTaskQueue)
	if k8sQueue == "" {
		k8sQueue = config.DefaultK8sTaskQueue
	}
	lambdaQueue := strings.TrimSpace(input.LambdaTaskQueue)
	if lambdaQueue == "" {
		lambdaQueue = config.DefaultLambdaTaskQueue
	}

	report := ProofReport{
		RunID:      runID,
		WorkflowID: info.WorkflowExecution.ID,
		StartedAt:  workflow.Now(ctx),
	}

	if err := workflow.SetQueryHandler(ctx, QueryStatus, func() (ProofReport, error) {
		snapshot := report
		snapshot.Steps = append([]StepResult(nil), report.Steps...)
		return snapshot, nil
	}); err != nil {
		return ProofReport{}, err
	}

	steps := []stepSpec{
		{
			ID:              StepK8sStorage,
			Name:            "Kubernetes worker S3 & DynamoDB",
			Worker:          WorkerK8s,
			ActivityName:    ActivityK8sStorage,
			TaskQueue:       k8sQueue,
			ScheduleToClose: k8sScheduleToClose,
			StartToClose:    stepStartToClose,
			Input:           StorageCheckInput{RunID: runID},
		},
		{
			ID:              StepLambdaStorage,
			Name:            "Lambda worker S3 & DynamoDB",
			Worker:          WorkerLambda,
			ActivityName:    ActivityLambdaStorage,
			TaskQueue:       lambdaQueue,
			ScheduleToClose: lambdaScheduleToClose,
			StartToClose:    stepStartToClose,
			Input:           StorageCheckInput{RunID: runID},
		},
		{
			ID:              StepBedrock,
			Name:            "Bedrock Claude Haiku 5.5",
			Worker:          WorkerLambda,
			ActivityName:    ActivityBedrock,
			TaskQueue:       lambdaQueue,
			ScheduleToClose: lambdaScheduleToClose,
			StartToClose:    stepStartToClose,
			Input:           BedrockCheckInput{RunID: runID},
		},
		{
			ID:              StepInternalRoute,
			Name:            "Lambda spec.internalRoutes HTTPS",
			Worker:          WorkerLambda,
			ActivityName:    ActivityInternalRoute,
			TaskQueue:       lambdaQueue,
			ScheduleToClose: lambdaScheduleToClose,
			StartToClose:    stepStartToClose,
			Input:           InternalRouteCheckInput{RunID: runID},
		},
		{
			ID:              StepLLMGateway,
			Name:            "Lambda LLM Gateway",
			Worker:          WorkerLambda,
			ActivityName:    ActivityLLMGateway,
			TaskQueue:       lambdaQueue,
			ScheduleToClose: lambdaScheduleToClose,
			StartToClose:    stepStartToClose,
			Input:           LLMGatewayCheckInput{RunID: runID},
		},
	}

	allPassed := true
	for _, spec := range steps {
		res := executeStep(ctx, spec)
		if !res.Passed {
			allPassed = false
		}
		report.Steps = append(report.Steps, res)
	}

	report.Passed = allPassed && len(report.Steps) > 0
	report.CompletedAt = workflow.Now(ctx)
	return report, nil
}

func executeStep(ctx workflow.Context, spec stepSpec) StepResult {
	started := workflow.Now(ctx)

	actCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:              spec.TaskQueue,
		ScheduleToCloseTimeout: spec.ScheduleToClose,
		StartToCloseTimeout:    spec.StartToClose,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: 1 * time.Second,
			MaximumAttempts: 2,
		},
	})

	var res StepResult
	err := workflow.ExecuteActivity(actCtx, spec.ActivityName, spec.Input).Get(ctx, &res)
	elapsed := workflow.Now(ctx).Sub(started).Round(time.Millisecond)

	if err != nil {
		return StepResult{
			ID:       spec.ID,
			Name:     spec.Name,
			Worker:   spec.Worker,
			Passed:   false,
			Error:    formatActivityError(err),
			Duration: elapsed.String(),
		}
	}

	res.ID = spec.ID
	res.Name = spec.Name
	if res.Worker == "" {
		res.Worker = spec.Worker
	}
	res.Duration = elapsed.String()
	return res
}

func formatActivityError(err error) string {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) && appErr.Message() != "" {
		return appErr.Message()
	}
	var actErr *temporal.ActivityError
	if errors.As(err, &actErr) {
		if cause := actErr.Unwrap(); cause != nil {
			return cause.Error()
		}
	}
	return err.Error()
}
