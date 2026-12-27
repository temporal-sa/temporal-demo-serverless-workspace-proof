package web

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
)

const (
	defaultRPCTimeout    = 10 * time.Second
	queryRPCTimeout      = 2 * time.Second
	listReportRPCTimeout = 3 * time.Second
)

// TemporalWorkflowService implements WorkflowService using a Temporal client.
type TemporalWorkflowService struct {
	client     client.Client
	taskQueues config.TaskQueues
	logger     *slog.Logger
}

// NewTemporalWorkflowService creates a WorkflowService backed by Temporal.
func NewTemporalWorkflowService(c client.Client, queues config.TaskQueues) *TemporalWorkflowService {
	return &TemporalWorkflowService{
		client:     c,
		taskQueues: queues,
		logger:     slog.Default(),
	}
}

func (t *TemporalWorkflowService) log() *slog.Logger {
	if t.logger != nil {
		return t.logger
	}
	return slog.Default()
}

// StartProof starts a ProofWorkflow execution on the Lambda worker task queue.
func (t *TemporalWorkflowService) StartProof(ctx context.Context) (string, error) {
	runID := generateRunID()
	workflowID := proof.WorkflowIDPrefix + runID

	opts := client.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: t.taskQueues.Lambda,
	}
	input := proof.ProofInput{
		RunID:           runID,
		K8sTaskQueue:    t.taskQueues.K8s,
		LambdaTaskQueue: t.taskQueues.Lambda,
	}

	rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()

	we, err := t.client.ExecuteWorkflow(rpcCtx, opts, proof.WorkflowName, input)
	if err != nil {
		return "", err
	}
	return we.GetID(), nil
}

// GetRun describes a workflow execution and loads its ProofReport when completed or queryable.
func (t *TemporalWorkflowService) GetRun(ctx context.Context, workflowID string) (*RunSummary, error) {
	descCtx, cancelDesc := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancelDesc()

	desc, err := t.client.DescribeWorkflowExecution(descCtx, workflowID, "")
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return nil, ErrRunNotFound
		}
		return nil, err
	}

	info := desc.GetWorkflowExecutionInfo()
	summary := summaryFromExecutionInfo(info)

	switch info.GetStatus() {
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		getCtx, cancelGet := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancelGet()
		var report proof.ProofReport
		if err := t.client.GetWorkflow(getCtx, summary.WorkflowID, summary.RunID).Get(getCtx, &report); err != nil {
			t.log().ErrorContext(ctx, "failed to load completed proof report",
				"workflow_id", summary.WorkflowID,
				"run_id", summary.RunID,
				"error", err,
			)
			return nil, fmt.Errorf("load proof report for %s: %w", summary.WorkflowID, err)
		}
		summary.Report = &report
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
		queryCtx, cancelQuery := context.WithTimeout(ctx, queryRPCTimeout)
		defer cancelQuery()
		val, err := t.client.QueryWorkflow(queryCtx, summary.WorkflowID, summary.RunID, proof.QueryStatus)
		if err != nil {
			t.log().WarnContext(ctx, "live proof status query failed",
				"workflow_id", summary.WorkflowID,
				"run_id", summary.RunID,
				"error", err,
			)
		} else {
			var report proof.ProofReport
			if err := val.Get(&report); err != nil {
				t.log().WarnContext(ctx, "failed to decode live proof status query",
					"workflow_id", summary.WorkflowID,
					"run_id", summary.RunID,
					"error", err,
				)
			} else {
				summary.Report = &report
			}
		}
	}

	return &summary, nil
}

// ListRuns lists recent ProofWorkflow executions from Temporal visibility.
func (t *TemporalWorkflowService) ListRuns(ctx context.Context, limit int) ([]RunSummary, error) {
	if limit <= 0 {
		limit = 20
	}

	listCtx, cancelList := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancelList()

	resp, err := t.client.ListWorkflow(listCtx, &workflowservice.ListWorkflowExecutionsRequest{
		PageSize: int32(limit),
		Query:    fmt.Sprintf("WorkflowType = '%s'", proof.WorkflowName),
	})
	if err != nil {
		return nil, err
	}

	execs := resp.GetExecutions()
	runs := make([]RunSummary, len(execs))
	for i, exec := range execs {
		runs[i] = summaryFromExecutionInfo(exec)
	}

	// Best-effort fetch of ProofReport for the most recent completed runs so the
	// table displays PASS/FAIL badges immediately.
	const maxReportFetch = 10
	var wg sync.WaitGroup
	fetched := 0
	for i := range runs {
		if runs[i].Status != StatusCompleted || fetched >= maxReportFetch {
			continue
		}
		fetched++
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			fetchCtx, cancel := context.WithTimeout(ctx, listReportRPCTimeout)
			defer cancel()
			var report proof.ProofReport
			if err := t.client.GetWorkflow(fetchCtx, runs[idx].WorkflowID, runs[idx].RunID).Get(fetchCtx, &report); err != nil {
				t.log().WarnContext(ctx, "failed to load proof report for listed run",
					"workflow_id", runs[idx].WorkflowID,
					"run_id", runs[idx].RunID,
					"error", err,
				)
				return
			}
			runs[idx].Report = &report
		}(i)
	}
	wg.Wait()

	return runs, nil
}

func summaryFromExecutionInfo(info *workflowpb.WorkflowExecutionInfo) RunSummary {
	summary := RunSummary{
		WorkflowID: info.GetExecution().GetWorkflowId(),
		RunID:      info.GetExecution().GetRunId(),
		Status:     formatExecutionStatus(info.GetStatus()),
	}
	if st := info.GetStartTime(); st != nil {
		summary.StartTime = st.AsTime()
	}
	if ct := info.GetCloseTime(); ct != nil {
		closed := ct.AsTime()
		summary.CloseTime = &closed
	}
	return summary
}

func formatExecutionStatus(status enumspb.WorkflowExecutionStatus) string {
	switch status {
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
		return StatusRunning
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		return StatusCompleted
	case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED:
		return StatusFailed
	case enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED:
		return StatusCanceled
	case enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED:
		return StatusTerminated
	case enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW:
		return StatusContinuedAsNew
	case enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		return StatusTimedOut
	default:
		return StatusUnknown
	}
}

func generateRunID() string {
	buf := make([]byte, 4)
	_, _ = rand.Read(buf)
	return fmt.Sprintf("%s-%s", time.Now().UTC().Format("20060102T150405Z"), hex.EncodeToString(buf))
}
