package web_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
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
	h := web.NewMux(newFakeWorkflowService(), config.TemporalUIConfig{}, "")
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
	h := web.NewMux(svc, config.TemporalUIConfig{URL: "https://ws-1.test.tmprl-demo.cloud/_temporal", Namespace: "ws-ns"}, "")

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
	h := web.NewMux(svc, config.TemporalUIConfig{URL: "https://ws-1.test.tmprl-demo.cloud/_temporal", Namespace: "ws-ns"}, "")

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

	h := web.NewMux(svc, config.TemporalUIConfig{URL: "https://ws-demo.test.tmprl-demo.cloud/_temporal", Namespace: "ws-demo-ns"}, "")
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

	h := web.NewMux(svc, config.TemporalUIConfig{Namespace: "default"}, "")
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

	h := web.NewMux(svc, config.TemporalUIConfig{URL: "https://ui.example.com", Namespace: "ns1"}, "")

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

	h := web.NewMux(svc, config.TemporalUIConfig{}, "")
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

func TestHandler_InternalProofEndpointAuthAndPayload(t *testing.T) {
	const secretToken = "super-secret-internal-token-98765"

	t.Run("valid bearer token returns verifiable JSON payload", func(t *testing.T) {
		h := web.NewMux(newFakeWorkflowService(), config.TemporalUIConfig{}, secretToken)
		req := httptest.NewRequest(http.MethodGet, "/internal/proof?runId=run-42", nil)
		req.Header.Set("Authorization", "Bearer "+secretToken)
		rec := httptest.NewRecorder()

		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), secretToken) {
			t.Fatal("response body must never leak INTERNAL_API_TOKEN")
		}
		var payload struct {
			Status    string `json:"status"`
			Service   string `json:"service"`
			Route     string `json:"route"`
			RunID     string `json:"runId"`
			Timestamp string `json:"timestamp"`
		}
		if err := json.NewDecoder(rec.Body).Decode(&payload); err != nil {
			t.Fatalf("decode JSON: %v", err)
		}
		if payload.Status != "ok" {
			t.Fatalf("status = %q, want ok", payload.Status)
		}
		if payload.Service != "serverless-workspace-proof-web" {
			t.Fatalf("service = %q, want serverless-workspace-proof-web", payload.Service)
		}
		if payload.Route != "/internal/proof" {
			t.Fatalf("route = %q, want /internal/proof", payload.Route)
		}
		if payload.RunID != "run-42" {
			t.Fatalf("runId = %q, want run-42", payload.RunID)
		}
		if payload.Timestamp == "" {
			t.Fatal("expected non-empty timestamp")
		}
	})

	t.Run("rejects missing, wrong scheme, and wrong token with 401", func(t *testing.T) {
		h := web.NewMux(newFakeWorkflowService(), config.TemporalUIConfig{}, secretToken)
		cases := []struct {
			name string
			auth string
		}{
			{name: "missing header", auth: ""},
			{name: "wrong scheme", auth: "Basic " + secretToken},
			{name: "wrong token", auth: "Bearer wrong-token"},
			{name: "empty bearer", auth: "Bearer "},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, "/internal/proof", nil)
				if tc.auth != "" {
					req.Header.Set("Authorization", tc.auth)
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)

				if rec.Code != http.StatusUnauthorized {
					t.Fatalf("status = %d, want 401", rec.Code)
				}
				if strings.Contains(rec.Body.String(), secretToken) {
					t.Fatal("401 response must never leak INTERNAL_API_TOKEN")
				}
			})
		}
	})

	t.Run("fails closed with 401 when INTERNAL_API_TOKEN is empty", func(t *testing.T) {
		h := web.NewMux(newFakeWorkflowService(), config.TemporalUIConfig{}, "")
		for _, auth := range []string{"", "Bearer ", "Bearer anything"} {
			req := httptest.NewRequest(http.MethodGet, "/internal/proof", nil)
			if auth != "" {
				req.Header.Set("Authorization", auth)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("auth=%q: status = %d, want 401 when token unconfigured", auth, rec.Code)
			}
		}
	})
}

func TestHandler_InternalProofRoundTripWithLambdaActivity(t *testing.T) {
	const secretToken = "shared-platform-token-42"

	srv := httptest.NewServer(web.NewMux(newFakeWorkflowService(), config.TemporalUIConfig{}, secretToken))
	defer srv.Close()

	okAct := proof.NewInternalRouteActivities(srv.Client(), srv.URL, secretToken)
	res, err := okAct.CheckInternalRoute(context.Background(), proof.InternalRouteCheckInput{RunID: "run-e2e-1"})
	if err != nil {
		t.Fatalf("CheckInternalRoute() with valid token failed: %v", err)
	}
	if !res.Passed {
		t.Fatalf("expected Passed=true, got %+v", res)
	}

	badAct := proof.NewInternalRouteActivities(srv.Client(), srv.URL, "wrong-token")
	if _, err := badAct.CheckInternalRoute(context.Background(), proof.InternalRouteCheckInput{RunID: "run-e2e-1"}); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 error for wrong token, got %v", err)
	}
}

func TestHandler_InspectRunDisplaysAllFiveStepsAndSummary(t *testing.T) {
	svc := newFakeWorkflowService()
	svc.addRun(&web.RunSummary{
		WorkflowID: "proof-all-five",
		Status:     "COMPLETED",
		StartTime:  time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC),
		Report: &proof.ProofReport{
			RunID:      "all-five",
			WorkflowID: "proof-all-five",
			Passed:     false,
			Steps: []proof.StepResult{
				{
					ID:     proof.StepK8sStorage,
					Name:   "Kubernetes worker S3 & DynamoDB",
					Worker: proof.WorkerK8s,
					Passed: true,
					Detail: "S3 and DynamoDB verified",
					Markers: &proof.StorageMarkers{
						S3:       &proof.S3Marker{Bucket: "b", Key: "proof/all-five/k8s-worker.txt", Value: "m1"},
						DynamoDB: &proof.DynamoDBMarker{Table: "t", PK: "proof#all-five#k8s-worker", Value: "m1"},
					},
				},
				{
					ID:     proof.StepLambdaStorage,
					Name:   "Lambda worker S3 & DynamoDB",
					Worker: proof.WorkerLambda,
					Passed: true,
					Detail: "S3 and DynamoDB verified",
					Markers: &proof.StorageMarkers{
						S3:       &proof.S3Marker{Bucket: "b", Key: "proof/all-five/lambda-worker.txt", Value: "m2"},
						DynamoDB: &proof.DynamoDBMarker{Table: "t", PK: "proof#all-five#lambda-worker", Value: "m2"},
					},
				},
				{
					ID:       proof.StepBedrock,
					Name:     "Bedrock Claude Haiku 5.5",
					Worker:   proof.WorkerLambda,
					Passed:   true,
					Detail:   "Bedrock model us.anthropic.claude-haiku-5-5 responded",
					Metadata: map[string]string{"modelId": "us.anthropic.claude-haiku-5-5", "response": "OK"},
				},
				{
					ID:       proof.StepInternalRoute,
					Name:     "Lambda spec.internalRoutes HTTPS",
					Worker:   proof.WorkerLambda,
					Passed:   true,
					Detail:   "Authenticated HTTPS call succeeded",
					Metadata: map[string]string{"url": "https://proof.internal.test.tmprl-demo.cloud/internal/proof"},
				},
				{
					ID:     proof.StepLLMGateway,
					Name:   "Lambda LLM Gateway",
					Worker: proof.WorkerLambda,
					Passed: false,
					Error:  "LLM Gateway returned HTTP 502",
				},
			},
		},
	})

	h := web.NewMux(svc, config.TemporalUIConfig{URL: "https://ws.test.tmprl-demo.cloud/_temporal", Namespace: "ws-ns"}, "")
	req := httptest.NewRequest(http.MethodGet, "/runs/proof-all-five", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	html := rec.Body.String()
	wantSubstrings := []string{
		"4/5 steps passed",
		"Kubernetes worker S3 &amp; DynamoDB",
		"Lambda worker S3 &amp; DynamoDB",
		"Bedrock Claude Haiku 5.5",
		"us.anthropic.claude-haiku-5-5",
		"Lambda spec.internalRoutes HTTPS",
		"https://proof.internal.test.tmprl-demo.cloud/internal/proof",
		"Lambda LLM Gateway",
		"LLM Gateway returned HTTP 502",
		"proof/all-five/k8s-worker.txt",
		"proof/all-five/lambda-worker.txt",
	}
	for _, want := range wantSubstrings {
		if !strings.Contains(html, want) {
			t.Errorf("HTML missing %q", want)
		}
	}
}

func TestMux_IndexDisplaysGetRunErrorAndFallbackRun(t *testing.T) {
	svc := newFakeWorkflowService()
	svc.addRun(&web.RunSummary{
		WorkflowID: "proof-latest",
		Status:     web.StatusCompleted,
		StartTime:  time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC),
	})
	svc.getRunErr = errors.New("temporal decode timeout")

	h := web.NewMux(svc, config.TemporalUIConfig{}, "")
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	html := rec.Body.String()
	if !strings.Contains(html, "temporal decode timeout") {
		t.Fatalf("index HTML must display GetRun error; got: %s", html)
	}
	if !strings.Contains(html, "proof-latest") {
		t.Fatalf("index HTML should still display fallback run summary")
	}
}

func TestMux_RunDetailPreservesBothListAndGetErrors(t *testing.T) {
	svc := newFakeWorkflowService()
	svc.listErr = errors.New("visibility store unavailable")
	svc.getRunErr = errors.New("describe rpc failed")

	h := web.NewMux(svc, config.TemporalUIConfig{}, "")
	req := httptest.NewRequest(http.MethodGet, "/runs/proof-broken", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	html := rec.Body.String()
	if !strings.Contains(html, "visibility store unavailable") {
		t.Fatalf("HTML dropped ListRuns error: %s", html)
	}
	if !strings.Contains(html, "describe rpc failed") {
		t.Fatalf("HTML dropped GetRun error: %s", html)
	}
}

func TestMux_RunningWorkflowShowsStepsOutOfFive(t *testing.T) {
	svc := newFakeWorkflowService()
	svc.addRun(&web.RunSummary{
		WorkflowID: "proof-in-progress",
		Status:     web.StatusRunning,
		StartTime:  time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC),
		Report: &proof.ProofReport{
			RunID:      "in-progress",
			WorkflowID: "proof-in-progress",
			Steps: []proof.StepResult{
				{ID: proof.StepK8sStorage, Name: "Kubernetes worker S3 & DynamoDB", Worker: proof.WorkerK8s, Passed: true},
			},
		},
	})

	h := web.NewMux(svc, config.TemporalUIConfig{}, "")
	req := httptest.NewRequest(http.MethodGet, "/runs/proof-in-progress", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	html := rec.Body.String()
	if !strings.Contains(html, "1/5 steps passed") {
		t.Fatalf("expected mid-run summary to show 1/5 steps passed, got: %s", html)
	}
}

func TestRunResponse_BadgeStylesTerminalFailuresAsFail(t *testing.T) {
	cases := []struct {
		name      string
		run       web.RunResponse
		wantLabel string
		wantClass string
	}{
		{
			name:      "running",
			run:       web.RunResponse{RunSummary: web.RunSummary{Status: web.StatusRunning}},
			wantLabel: "RUNNING",
			wantClass: "badge-running",
		},
		{
			name: "completed passed",
			run: web.RunResponse{RunSummary: web.RunSummary{
				Status: web.StatusCompleted,
				Report: &proof.ProofReport{Passed: true},
			}},
			wantLabel: "PASS",
			wantClass: "badge-pass",
		},
		{
			name: "completed failed report",
			run: web.RunResponse{RunSummary: web.RunSummary{
				Status: web.StatusCompleted,
				Report: &proof.ProofReport{Passed: false},
			}},
			wantLabel: "FAIL",
			wantClass: "badge-fail",
		},
		{
			name:      "workflow FAILED without report",
			run:       web.RunResponse{RunSummary: web.RunSummary{Status: web.StatusFailed}},
			wantLabel: "FAILED",
			wantClass: "badge-fail",
		},
		{
			name:      "workflow TIMED_OUT without report",
			run:       web.RunResponse{RunSummary: web.RunSummary{Status: web.StatusTimedOut}},
			wantLabel: "TIMED_OUT",
			wantClass: "badge-fail",
		},
		{
			name:      "workflow TERMINATED without report",
			run:       web.RunResponse{RunSummary: web.RunSummary{Status: web.StatusTerminated}},
			wantLabel: "TERMINATED",
			wantClass: "badge-fail",
		},
		{
			name:      "workflow CANCELED without report",
			run:       web.RunResponse{RunSummary: web.RunSummary{Status: web.StatusCanceled}},
			wantLabel: "CANCELED",
			wantClass: "badge-fail",
		},
		{
			name:      "unknown status without report",
			run:       web.RunResponse{RunSummary: web.RunSummary{Status: web.StatusUnknown}},
			wantLabel: "UNKNOWN",
			wantClass: "badge-neutral",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.run.Badge()
			if got.Label != tc.wantLabel || got.Class != tc.wantClass {
				t.Fatalf("Badge() = %+v, want {Label:%q Class:%q}", got, tc.wantLabel, tc.wantClass)
			}
		})
	}
}
