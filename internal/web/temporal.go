package web

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
)

// TemporalWorkflowService implements WorkflowService using a Temporal client.
type TemporalWorkflowService struct {
	client     client.Client
	taskQueues config.TaskQueues
}

// NewTemporalWorkflowService creates a WorkflowService backed by Temporal.
func NewTemporalWorkflowService(c client.Client, queues config.TaskQueues) *TemporalWorkflowService {
	return &TemporalWorkflowService{
		client:     c,
		taskQueues: queues,
	}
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

	we, err := t.client.ExecuteWorkflow(ctx, opts, proof.WorkflowName, input)
	if err != nil {
		return "", err
	}
	return we.GetID(), nil
}

// GetRun describes a workflow execution and loads its ProofReport when completed or queryable.
func (t *TemporalWorkflowService) GetRun(ctx context.Context, workflowID string) (*RunSummary, error) {
	desc, err := t.client.DescribeWorkflowExecution(ctx, workflowID, "")
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return nil, ErrRunNotFound
		}
		return nil, err
	}

	info := desc.GetWorkflowExecutionInfo()
	summary := &RunSummary{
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

	switch info.GetStatus() {
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		var report proof.ProofReport
		if err := t.client.GetWorkflow(ctx, summary.WorkflowID, summary.RunID).Get(ctx, &report); err == nil {
			summary.Report = &report
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
		queryCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if val, err := t.client.QueryWorkflow(queryCtx, summary.WorkflowID, summary.RunID, proof.QueryStatus); err == nil {
			var report proof.ProofReport
			if err := val.Get(&report); err == nil {
				summary.Report = &report
			}
		}
	}

	return summary, nil
}

// ListRuns lists recent ProofWorkflow executions from Temporal visibility.
func (t *TemporalWorkflowService) ListRuns(ctx context.Context, limit int) ([]RunSummary, error) {
	if limit <= 0 {
		limit = 20
	}
	resp, err := t.client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		PageSize: int32(limit),
		Query:    fmt.Sprintf("WorkflowType = '%s'", proof.WorkflowName),
	})
	if err != nil {
		return nil, err
	}

	execs := resp.GetExecutions()
	runs := make([]RunSummary, len(execs))
	for i, exec := range execs {
		runs[i] = RunSummary{
			WorkflowID: exec.GetExecution().GetWorkflowId(),
			RunID:      exec.GetExecution().GetRunId(),
			Status:     formatExecutionStatus(exec.GetStatus()),
		}
		if st := exec.GetStartTime(); st != nil {
			runs[i].StartTime = st.AsTime()
		}
		if ct := exec.GetCloseTime(); ct != nil {
			closed := ct.AsTime()
			runs[i].CloseTime = &closed
		}
	}

	// Best-effort fetch of ProofReport for the most recent completed runs so the
	// table displays PASS/FAIL badges immediately.
	const maxReportFetch = 10
	var wg sync.WaitGroup
	fetched := 0
	for i := range runs {
		if runs[i].Status != "COMPLETED" || fetched >= maxReportFetch {
			continue
		}
		fetched++
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			fetchCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			var report proof.ProofReport
			if err := t.client.GetWorkflow(fetchCtx, runs[idx].WorkflowID, runs[idx].RunID).Get(fetchCtx, &report); err == nil {
				runs[idx].Report = &report
			}
		}(i)
	}
	wg.Wait()

	return runs, nil
}

func formatExecutionStatus(status enumspb.WorkflowExecutionStatus) string {
	s := status.String()
	s = strings.TrimPrefix(s, "WORKFLOW_EXECUTION_STATUS_")
	if s == "" || s == "UNSPECIFIED" {
		return "UNKNOWN"
	}
	return s
}

func generateRunID() string {
	buf := make([]byte, 4)
	_, _ = rand.Read(buf)
	return fmt.Sprintf("%s-%s", time.Now().UTC().Format("20060102T150405Z"), hex.EncodeToString(buf))
}
