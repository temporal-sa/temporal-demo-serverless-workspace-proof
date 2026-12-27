package web

import (
	"bytes"
	"context"
	"errors"
	"html/template"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
)

type fakeTemporalClient struct {
	client.Client

	executeFn     func(ctx context.Context, options client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error)
	describeFn    func(ctx context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
	getWorkflowFn func(ctx context.Context, workflowID string, runID string) client.WorkflowRun
	queryFn       func(ctx context.Context, workflowID string, runID string, queryType string, args ...any) (converter.EncodedValue, error)
	listFn        func(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error)
}

func (f *fakeTemporalClient) ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error) {
	return f.executeFn(ctx, options, workflow, args...)
}

func (f *fakeTemporalClient) DescribeWorkflowExecution(ctx context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return f.describeFn(ctx, workflowID, runID)
}

func (f *fakeTemporalClient) GetWorkflow(ctx context.Context, workflowID string, runID string) client.WorkflowRun {
	return f.getWorkflowFn(ctx, workflowID, runID)
}

func (f *fakeTemporalClient) QueryWorkflow(ctx context.Context, workflowID string, runID string, queryType string, args ...any) (converter.EncodedValue, error) {
	return f.queryFn(ctx, workflowID, runID, queryType, args...)
}

func (f *fakeTemporalClient) ListWorkflow(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	return f.listFn(ctx, request)
}

type fakeWorkflowRun struct {
	client.WorkflowRun
	id     string
	runID  string
	report proof.ProofReport
	getErr error
	gotCtx context.Context
}

func (r *fakeWorkflowRun) GetID() string    { return r.id }
func (r *fakeWorkflowRun) GetRunID() string { return r.runID }
func (r *fakeWorkflowRun) Get(ctx context.Context, valuePtr any) error {
	r.gotCtx = ctx
	if r.getErr != nil {
		return r.getErr
	}
	if ptr, ok := valuePtr.(*proof.ProofReport); ok {
		*ptr = r.report
	}
	return nil
}

type fakeEncodedValue struct {
	report proof.ProofReport
	getErr error
}

func (v fakeEncodedValue) HasValue() bool { return true }
func (v fakeEncodedValue) Get(valuePtr any) error {
	if v.getErr != nil {
		return v.getErr
	}
	if ptr, ok := valuePtr.(*proof.ProofReport); ok {
		*ptr = v.report
	}
	return nil
}

func newTestLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func TestFormatExecutionStatus(t *testing.T) {
	cases := []struct {
		in   enumspb.WorkflowExecutionStatus
		want string
	}{
		{enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, StatusRunning},
		{enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, StatusCompleted},
		{enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, StatusFailed},
		{enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, StatusTimedOut},
		{enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, StatusTerminated},
		{enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED, StatusCanceled},
		{enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, StatusContinuedAsNew},
		{enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED, StatusUnknown},
	}
	for _, tc := range cases {
		if got := formatExecutionStatus(tc.in); got != tc.want {
			t.Errorf("formatExecutionStatus(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestSummaryFromExecutionInfo(t *testing.T) {
	started := time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC)
	closed := time.Date(2026, 12, 27, 8, 1, 0, 0, time.UTC)

	info := &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: "proof-123",
			RunId:      "run-abc",
		},
		Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		StartTime: timestamppb.New(started),
		CloseTime: timestamppb.New(closed),
	}

	got := summaryFromExecutionInfo(info)
	if got.WorkflowID != "proof-123" || got.RunID != "run-abc" {
		t.Fatalf("unexpected IDs: %+v", got)
	}
	if got.Status != StatusCompleted {
		t.Fatalf("Status = %q, want %q", got.Status, StatusCompleted)
	}
	if !got.StartTime.Equal(started) {
		t.Fatalf("StartTime = %v, want %v", got.StartTime, started)
	}
	if got.CloseTime == nil || !got.CloseTime.Equal(closed) {
		t.Fatalf("CloseTime = %v, want %v", got.CloseTime, closed)
	}
}

func TestTemporalWorkflowService_StartProofSetsDeadlineAndQueues(t *testing.T) {
	var gotDeadline bool
	var gotOpts client.StartWorkflowOptions
	var gotInput proof.ProofInput

	fc := &fakeTemporalClient{
		executeFn: func(ctx context.Context, options client.StartWorkflowOptions, _ any, args ...any) (client.WorkflowRun, error) {
			_, gotDeadline = ctx.Deadline()
			gotOpts = options
			if len(args) > 0 {
				gotInput, _ = args[0].(proof.ProofInput)
			}
			return &fakeWorkflowRun{id: options.ID}, nil
		},
	}

	svc := NewTemporalWorkflowService(fc, config.TaskQueues{K8s: "q-k8s", Lambda: "q-lambda"})
	wfID, err := svc.StartProof(context.Background())
	if err != nil {
		t.Fatalf("StartProof() error = %v", err)
	}
	if !gotDeadline {
		t.Fatal("expected bounded RPC deadline on ExecuteWorkflow context")
	}
	if gotOpts.TaskQueue != "q-lambda" {
		t.Fatalf("TaskQueue = %q, want q-lambda", gotOpts.TaskQueue)
	}
	if !strings.HasPrefix(wfID, proof.WorkflowIDPrefix) {
		t.Fatalf("wfID = %q, want prefix %q", wfID, proof.WorkflowIDPrefix)
	}
	if gotInput.K8sTaskQueue != "q-k8s" || gotInput.LambdaTaskQueue != "q-lambda" {
		t.Fatalf("ProofInput queues = %+v", gotInput)
	}
}

func TestTemporalWorkflowService_GetRunErrorsAndVisibility(t *testing.T) {
	t.Run("not found maps to ErrRunNotFound", func(t *testing.T) {
		var descHasDeadline bool
		fc := &fakeTemporalClient{
			describeFn: func(ctx context.Context, _, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
				_, descHasDeadline = ctx.Deadline()
				return nil, serviceerror.NewNotFound("missing")
			},
		}
		svc := NewTemporalWorkflowService(fc, config.TaskQueues{})
		_, err := svc.GetRun(context.Background(), "proof-missing")
		if !errors.Is(err, ErrRunNotFound) {
			t.Fatalf("err = %v, want ErrRunNotFound", err)
		}
		if !descHasDeadline {
			t.Fatal("expected bounded RPC deadline on DescribeWorkflowExecution")
		}
	})

	t.Run("completed run surfaces and logs GetWorkflow Get error", func(t *testing.T) {
		var logBuf bytes.Buffer
		run := &fakeWorkflowRun{
			id:     "proof-corrupt",
			runID:  "run-1",
			getErr: errors.New("payload decode failed"),
		}
		fc := &fakeTemporalClient{
			describeFn: func(_ context.Context, wfID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
				return &workflowservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
						Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: "run-1"},
						Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
					},
				}, nil
			},
			getWorkflowFn: func(_ context.Context, _, _ string) client.WorkflowRun {
				return run
			},
		}
		svc := NewTemporalWorkflowService(fc, config.TaskQueues{})
		svc.logger = newTestLogger(&logBuf)

		_, err := svc.GetRun(context.Background(), "proof-corrupt")
		if err == nil || !strings.Contains(err.Error(), "payload decode failed") {
			t.Fatalf("expected GetRun error surfacing payload decode failure, got %v", err)
		}
		if _, ok := run.gotCtx.Deadline(); !ok {
			t.Fatal("expected bounded RPC deadline on GetWorkflow().Get()")
		}
		if !strings.Contains(logBuf.String(), "payload decode failed") {
			t.Fatalf("expected error to be logged, got logs: %s", logBuf.String())
		}
	})

	t.Run("running run logs query and decode errors without failing GetRun", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			queryErr error
			valErr   error
			wantLog  string
		}{
			{name: "query RPC error", queryErr: errors.New("query timeout"), wantLog: "query timeout"},
			{name: "query decode error", valErr: errors.New("bad json payload"), wantLog: "bad json payload"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var logBuf bytes.Buffer
				fc := &fakeTemporalClient{
					describeFn: func(_ context.Context, wfID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
						return &workflowservice.DescribeWorkflowExecutionResponse{
							WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
								Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: "run-2"},
								Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
							},
						}, nil
					},
					queryFn: func(_ context.Context, _, _, _ string, _ ...any) (converter.EncodedValue, error) {
						if tc.queryErr != nil {
							return nil, tc.queryErr
						}
						return fakeEncodedValue{getErr: tc.valErr}, nil
					},
				}
				svc := NewTemporalWorkflowService(fc, config.TaskQueues{})
				svc.logger = newTestLogger(&logBuf)

				summary, err := svc.GetRun(context.Background(), "proof-running")
				if err != nil {
					t.Fatalf("GetRun() on RUNNING workflow should still return summary, got err: %v", err)
				}
				if summary.Status != StatusRunning {
					t.Fatalf("Status = %q, want %q", summary.Status, StatusRunning)
				}
				if !strings.Contains(logBuf.String(), tc.wantLog) {
					t.Fatalf("expected warning log containing %q, got: %s", tc.wantLog, logBuf.String())
				}
			})
		}
	})
}

func TestTemporalWorkflowService_ListRunsLogsReportFetchFailureAndSetsDeadline(t *testing.T) {
	var logBuf bytes.Buffer
	var listHasDeadline bool

	fc := &fakeTemporalClient{
		listFn: func(ctx context.Context, _ *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
			_, listHasDeadline = ctx.Deadline()
			return &workflowservice.ListWorkflowExecutionsResponse{
				Executions: []*workflowpb.WorkflowExecutionInfo{
					{
						Execution: &commonpb.WorkflowExecution{WorkflowId: "proof-ok", RunId: "r1"},
						Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
					},
					{
						Execution: &commonpb.WorkflowExecution{WorkflowId: "proof-bad-report", RunId: "r2"},
						Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
					},
				},
			}, nil
		},
		getWorkflowFn: func(_ context.Context, wfID, runID string) client.WorkflowRun {
			if wfID == "proof-bad-report" {
				return &fakeWorkflowRun{id: wfID, runID: runID, getErr: errors.New("history unavailable")}
			}
			return &fakeWorkflowRun{
				id:     wfID,
				runID:  runID,
				report: proof.ProofReport{WorkflowID: wfID, Passed: true},
			}
		},
	}

	svc := NewTemporalWorkflowService(fc, config.TaskQueues{})
	svc.logger = newTestLogger(&logBuf)

	runs, err := svc.ListRuns(context.Background(), 10)
	if err != nil {
		t.Fatalf("ListRuns() error = %v", err)
	}
	if !listHasDeadline {
		t.Fatal("expected bounded RPC deadline on ListWorkflow")
	}
	if len(runs) != 2 {
		t.Fatalf("len(runs) = %d, want 2", len(runs))
	}
	if runs[0].Report == nil || !runs[0].Report.Passed {
		t.Fatalf("expected first run report to load, got %+v", runs[0].Report)
	}
	if runs[1].Report != nil {
		t.Fatalf("expected second run report to be nil on error, got %+v", runs[1].Report)
	}
	if !strings.Contains(logBuf.String(), "history unavailable") {
		t.Fatalf("expected per-run fetch error to be logged, got: %s", logBuf.String())
	}
}

func TestRenderPage_BuffersAndReturns500OnTemplateError(t *testing.T) {
	var logBuf bytes.Buffer
	broken := template.Must(template.New("broken").Parse(`<html>partial{{.NonExistentField}}</html>`))

	s := &server{
		tmpl:   broken,
		logger: newTestLogger(&logBuf),
	}

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	s.renderPage(rec, req, http.StatusOK, pageData{})

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500 on template error", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "<html>partial") {
		t.Fatalf("response leaked partial HTML before template failure: %q", rec.Body.String())
	}
	if !strings.Contains(logBuf.String(), "NonExistentField") {
		t.Fatalf("expected template error to be logged, got: %s", logBuf.String())
	}
}
