package web_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/web"
)

type fakeWorkflowService struct {
	runs      map[string]*web.RunSummary
	order     []string
	nextSeq   int
	startErr  error
	listErr   error
	getRunErr error
}

func newFakeWorkflowService() *fakeWorkflowService {
	return &fakeWorkflowService{
		runs: make(map[string]*web.RunSummary),
	}
}

func (f *fakeWorkflowService) addRun(run *web.RunSummary) {
	f.runs[run.WorkflowID] = run
	f.order = append([]string{run.WorkflowID}, f.order...)
}

func (f *fakeWorkflowService) StartProof(_ context.Context) (string, error) {
	if f.startErr != nil {
		return "", f.startErr
	}
	f.nextSeq++
	wfID := fmt.Sprintf("proof-test-%d", f.nextSeq)
	f.addRun(&web.RunSummary{
		WorkflowID: wfID,
		Status:     "RUNNING",
		StartTime:  time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC),
	})
	return wfID, nil
}

func (f *fakeWorkflowService) GetRun(_ context.Context, workflowID string) (*web.RunSummary, error) {
	if f.getRunErr != nil {
		return nil, f.getRunErr
	}
	run, ok := f.runs[workflowID]
	if !ok {
		return nil, web.ErrRunNotFound
	}
	return run, nil
}

func (f *fakeWorkflowService) ListRuns(_ context.Context, limit int) ([]web.RunSummary, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	var out []web.RunSummary
	for _, id := range f.order {
		if limit > 0 && len(out) >= limit {
			break
		}
		out = append(out, *f.runs[id])
	}
	return out, nil
}

func TestHandler_Healthz(t *testing.T) {
	h := web.NewHandler(newFakeWorkflowService(), "", "")
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if strings.TrimSpace(rec.Body.String()) != "ok" {
		t.Fatalf("body = %q, want ok", rec.Body.String())
	}
}

func TestHandler_StartProofRedirectsToRunDetail(t *testing.T) {
	svc := newFakeWorkflowService()
	h := web.NewHandler(svc, "https://ws-1.test.tmprl-demo.cloud/_temporal", "ws-ns")

	req := httptest.NewRequest(http.MethodPost, "/runs", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusSeeOther {
		t.Fatalf("status = %d, want 303", rec.Code)
	}
	if got := rec.Header().Get("Location"); got != "/runs/proof-test-1" {
		t.Fatalf("Location = %q, want /runs/proof-test-1", got)
	}
}

func TestHandler_StartProofJSON(t *testing.T) {
	svc := newFakeWorkflowService()
	h := web.NewHandler(svc, "https://ws-1.test.tmprl-demo.cloud/_temporal", "ws-ns")

	req := httptest.NewRequest(http.MethodPost, "/api/runs", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", rec.Code)
	}
	var body struct {
		WorkflowID    string `json:"workflowId"`
		TemporalUIURL string `json:"temporalUiUrl"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("decode JSON: %v", err)
	}
	if body.WorkflowID != "proof-test-1" {
		t.Fatalf("workflowId = %q, want proof-test-1", body.WorkflowID)
	}
	wantURL := "https://ws-1.test.tmprl-demo.cloud/_temporal/namespaces/ws-ns/workflows/proof-test-1"
	if body.TemporalUIURL != wantURL {
		t.Fatalf("temporalUiUrl = %q, want %q", body.TemporalUIURL, wantURL)
	}
}

func TestHandler_InspectRunDisplaysStepsErrorsMarkersAndTemporalUILink(t *testing.T) {
	svc := newFakeWorkflowService()
	closed := time.Date(2026, 12, 27, 8, 0, 5, 0, time.UTC)
	svc.addRun(&web.RunSummary{
		WorkflowID: "proof-run-99",
		Status:     "COMPLETED",
		StartTime:  time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC),
		CloseTime:  &closed,
		Report: &proof.ProofReport{
			RunID:      "run-99",
			WorkflowID: "proof-run-99",
			Passed:     false,
			Steps: []proof.StepResult{
				{
					ID:     proof.StepK8sStorage,
					Name:   "Kubernetes worker S3 & DynamoDB",
					Worker: proof.WorkerK8s,
					Passed: true,
					Detail: "S3 and DynamoDB verified",
					Markers: &proof.StorageMarkers{
						S3: &proof.S3Marker{
							Bucket: "fieldkit-test-proof-bucket",
							Key:    "proof/run-99/k8s-worker.txt",
							Value:  "proof-marker:run-99:k8s-worker",
						},
						DynamoDB: &proof.DynamoDBMarker{
							Table: "fieldkit-test-proof-table",
							PK:    "proof#run-99#k8s-worker",
							Value: "proof-marker:run-99:k8s-worker",
						},
					},
				},
				{
					ID:     proof.StepLambdaStorage,
					Name:   "Lambda worker S3 & DynamoDB",
					Worker: proof.WorkerLambda,
					Passed: false,
					Error:  "s3 put denied: AccessDenied",
				},
			},
		},
	})

	h := web.NewHandler(svc, "https://ws-demo.test.tmprl-demo.cloud/_temporal", "ws-demo-ns")
	req := httptest.NewRequest(http.MethodGet, "/runs/proof-run-99", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	html := rec.Body.String()
	wantSubstrings := []string{
		"proof-run-99",
		"https://ws-demo.test.tmprl-demo.cloud/_temporal/namespaces/ws-demo-ns/workflows/proof-run-99",
		"Kubernetes worker S3 &amp; DynamoDB",
		"Lambda worker S3 &amp; DynamoDB",
		"s3 put denied: AccessDenied",
		"fieldkit-test-proof-bucket",
		"proof/run-99/k8s-worker.txt",
		"fieldkit-test-proof-table",
		"proof#run-99#k8s-worker",
		"proof-marker:run-99:k8s-worker",
	}
	for _, want := range wantSubstrings {
		if !strings.Contains(html, want) {
			t.Errorf("HTML missing %q", want)
		}
	}
}

func TestHandler_IndexListsRecentRunsAndNeverHardCodesTemporalUIURL(t *testing.T) {
	svc := newFakeWorkflowService()
	svc.addRun(&web.RunSummary{
		WorkflowID: "proof-older",
		Status:     "COMPLETED",
		StartTime:  time.Date(2026, 12, 27, 7, 0, 0, 0, time.UTC),
	})
	svc.addRun(&web.RunSummary{
		WorkflowID: "proof-latest",
		Status:     "RUNNING",
		StartTime:  time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC),
	})

	h := web.NewHandler(svc, "", "default")
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	html := rec.Body.String()
	if !strings.Contains(html, "proof-latest") || !strings.Contains(html, "proof-older") {
		t.Fatalf("expected both recent runs in index page")
	}
	if !strings.Contains(html, `action="/runs"`) {
		t.Fatalf("expected start form action=/runs in index page")
	}
	if strings.Contains(html, "cloud.temporal.io") {
		t.Fatalf("HTML must never hard-code cloud.temporal.io when TEMPORAL_UI_URL is unset")
	}
}

func TestHandler_APIGetAndListRuns(t *testing.T) {
	svc := newFakeWorkflowService()
	svc.addRun(&web.RunSummary{
		WorkflowID: "proof-api-1",
		Status:     "COMPLETED",
		StartTime:  time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC),
		Report: &proof.ProofReport{
			WorkflowID: "proof-api-1",
			Passed:     true,
		},
	})

	h := web.NewHandler(svc, "https://ui.example.com", "ns1")

	listReq := httptest.NewRequest(http.MethodGet, "/api/runs", nil)
	listRec := httptest.NewRecorder()
	h.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatalf("GET /api/runs status = %d, want 200", listRec.Code)
	}

	getReq := httptest.NewRequest(http.MethodGet, "/api/runs/proof-api-1", nil)
	getRec := httptest.NewRecorder()
	h.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET /api/runs/proof-api-1 status = %d, want 200", getRec.Code)
	}
	var got web.RunResponse
	if err := json.NewDecoder(getRec.Body).Decode(&got); err != nil {
		t.Fatalf("decode run JSON: %v", err)
	}
	if got.WorkflowID != "proof-api-1" || got.Report == nil || !got.Report.Passed {
		t.Fatalf("unexpected run JSON: %+v", got)
	}
	if got.TemporalUIURL != "https://ui.example.com/namespaces/ns1/workflows/proof-api-1" {
		t.Fatalf("TemporalUIURL = %q", got.TemporalUIURL)
	}
}

func TestHandler_RunningWorkflowWithEmptyReportShowsRunningHintAndAutoRefresh(t *testing.T) {
	svc := newFakeWorkflowService()
	svc.addRun(&web.RunSummary{
		WorkflowID: "proof-paused",
		Status:     "RUNNING",
		StartTime:  time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC),
		Report: &proof.ProofReport{
			RunID:      "paused",
			WorkflowID: "proof-paused",
		},
	})

	h := web.NewHandler(svc, "", "")
	req := httptest.NewRequest(http.MethodGet, "/runs/proof-paused", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	html := rec.Body.String()
	if !strings.Contains(html, `http-equiv="refresh"`) {
		t.Fatalf("expected auto-refresh meta tag for RUNNING workflow")
	}
	if !strings.Contains(html, "currently executing") {
		t.Fatalf("expected running hint even when query returned 0 completed steps")
	}
}
