package web

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"html/template"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
)

// Workflow execution status strings formatted from Temporal execution status enums.
const (
	StatusRunning        = "RUNNING"
	StatusCompleted      = "COMPLETED"
	StatusFailed         = "FAILED"
	StatusTimedOut       = "TIMED_OUT"
	StatusTerminated     = "TERMINATED"
	StatusCanceled       = "CANCELED"
	StatusContinuedAsNew = "CONTINUED_AS_NEW"
	StatusUnknown        = "UNKNOWN"
)

// ErrRunNotFound is returned when a workflow execution ID does not exist.
var ErrRunNotFound = errors.New("proof run not found")

// RunSummary represents a proof workflow execution and its structured report when available.
type RunSummary struct {
	WorkflowID string             `json:"workflowId"`
	RunID      string             `json:"runId,omitempty"`
	Status     string             `json:"status"`
	StartTime  time.Time          `json:"startTime"`
	CloseTime  *time.Time         `json:"closeTime,omitempty"`
	Report     *proof.ProofReport `json:"report,omitempty"`
}

// RunBadge pairs a human-readable badge label with its CSS class.
type RunBadge struct {
	Label string
	Class string
}

// RunResponse augments RunSummary with the platform-derived Temporal UI link.
type RunResponse struct {
	RunSummary
	TemporalUIURL string `json:"temporalUiUrl,omitempty"`
}

// IsRunning reports whether this run is currently executing.
func (r RunResponse) IsRunning() bool {
	return strings.EqualFold(r.Status, StatusRunning)
}

// Badge returns the display label and CSS class for this workflow run.
func (r RunResponse) Badge() RunBadge {
	if r.IsRunning() {
		return RunBadge{Label: StatusRunning, Class: "badge-running"}
	}
	if r.Report != nil {
		if r.Report.Passed {
			return RunBadge{Label: "PASS", Class: "badge-pass"}
		}
		return RunBadge{Label: "FAIL", Class: "badge-fail"}
	}
	switch strings.ToUpper(strings.TrimSpace(r.Status)) {
	case StatusFailed, StatusTimedOut, StatusTerminated, StatusCanceled:
		return RunBadge{Label: strings.ToUpper(strings.TrimSpace(r.Status)), Class: "badge-fail"}
	default:
		return RunBadge{Label: r.Status, Class: "badge-neutral"}
	}
}

// WorkflowService defines the Temporal operations used by the web UI.
type WorkflowService interface {
	StartProof(ctx context.Context) (workflowID string, err error)
	GetRun(ctx context.Context, workflowID string) (*RunSummary, error)
	ListRuns(ctx context.Context, limit int) ([]RunSummary, error)
}

const (
	// InternalProofPath is the route exposed via spec.internalRoutes and verified by lambda-worker.
	InternalProofPath = "/internal/proof"
	// InternalProofServiceName is the service identifier returned by /internal/proof.
	InternalProofServiceName = "serverless-workspace-proof-web"
)

// InternalProofResponse is the JSON payload returned by GET /internal/proof.
type InternalProofResponse struct {
	Status    string `json:"status"`
	Service   string `json:"service"`
	Route     string `json:"route"`
	RunID     string `json:"runId,omitempty"`
	Timestamp string `json:"timestamp"`
}

type server struct {
	svc           WorkflowService
	ui            config.TemporalUIConfig
	internalToken string
	tmpl          *template.Template
	logger        *slog.Logger
}

// NewMux builds the *http.ServeMux for the proof demo web UI, JSON API, and /internal/proof.
func NewMux(svc WorkflowService, ui config.TemporalUIConfig, internalToken string) *http.ServeMux {
	s := &server{
		svc: svc,
		ui: config.TemporalUIConfig{
			URL:       strings.TrimSpace(ui.URL),
			Namespace: strings.TrimSpace(ui.Namespace),
		},
		internalToken: strings.TrimSpace(internalToken),
		tmpl:          pageTemplate,
		logger:        slog.Default(),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET "+InternalProofPath, s.handleInternalProof)
	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.HandleFunc("POST /runs", s.handleStartRunHTML)
	mux.HandleFunc("GET /runs/{id}", s.handleRunDetailHTML)
	mux.HandleFunc("GET /api/runs", s.handleListRunsJSON)
	mux.HandleFunc("POST /api/runs", s.handleStartRunJSON)
	mux.HandleFunc("GET /api/runs/{id}", s.handleRunDetailJSON)
	return mux
}

func (s *server) log() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.Default()
}

func (s *server) handleInternalProof(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternal(r.Header.Get("Authorization")) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	writeJSON(w, http.StatusOK, InternalProofResponse{
		Status:    "ok",
		Service:   InternalProofServiceName,
		Route:     InternalProofPath,
		RunID:     strings.TrimSpace(r.URL.Query().Get("runId")),
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	})
}

func (s *server) authorizeInternal(authHeader string) bool {
	if s.internalToken == "" {
		return false
	}
	provided, ok := strings.CutPrefix(authHeader, "Bearer ")
	if !ok || provided == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(provided), []byte(s.internalToken)) == 1
}

func (s *server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *server) handleStartRunHTML(w http.ResponseWriter, r *http.Request) {
	wfID, err := s.svc.StartProof(r.Context())
	if err != nil {
		s.log().ErrorContext(r.Context(), "failed to start proof workflow", "error", err)
		s.renderPage(w, r, http.StatusInternalServerError, pageData{
			ErrorMessage: "Failed to start proof workflow: " + err.Error(),
		})
		return
	}
	http.Redirect(w, r, "/runs/"+url.PathEscape(wfID), http.StatusSeeOther)
}

func (s *server) handleIndex(w http.ResponseWriter, r *http.Request) {
	runs, listErr := s.svc.ListRuns(r.Context(), 20)
	data := pageData{
		Runs: s.toResponses(runs),
	}
	var errs []string
	if listErr != nil {
		s.log().ErrorContext(r.Context(), "failed to list recent proof runs", "error", listErr)
		errs = append(errs, "Failed to list recent proof runs: "+listErr.Error())
	}
	if len(runs) > 0 {
		selected, getErr := s.svc.GetRun(r.Context(), runs[0].WorkflowID)
		if getErr == nil {
			resp := s.toResponse(*selected)
			data.Selected = &resp
		} else {
			s.log().ErrorContext(r.Context(), "failed to load latest proof run",
				"workflow_id", runs[0].WorkflowID,
				"error", getErr,
			)
			errs = append(errs, "Failed to load latest proof run "+runs[0].WorkflowID+": "+getErr.Error())
			resp := s.toResponse(runs[0])
			data.Selected = &resp
		}
	}
	data.ErrorMessage = strings.Join(errs, "; ")
	s.renderPage(w, r, http.StatusOK, data)
}

func (s *server) handleRunDetailHTML(w http.ResponseWriter, r *http.Request) {
	wfID := r.PathValue("id")
	runs, listErr := s.svc.ListRuns(r.Context(), 20)
	data := pageData{
		Runs: s.toResponses(runs),
	}
	var errs []string
	if listErr != nil {
		s.log().ErrorContext(r.Context(), "failed to list recent proof runs", "error", listErr)
		errs = append(errs, "Failed to list recent proof runs: "+listErr.Error())
	}

	run, getErr := s.svc.GetRun(r.Context(), wfID)
	if getErr != nil {
		status := http.StatusInternalServerError
		if errors.Is(getErr, ErrRunNotFound) {
			status = http.StatusNotFound
			s.log().WarnContext(r.Context(), "proof run not found", "workflow_id", wfID)
		} else {
			s.log().ErrorContext(r.Context(), "failed to load proof run", "workflow_id", wfID, "error", getErr)
		}
		errs = append(errs, "Could not load workflow "+wfID+": "+getErr.Error())
		data.ErrorMessage = strings.Join(errs, "; ")
		s.renderPage(w, r, status, data)
		return
	}

	data.ErrorMessage = strings.Join(errs, "; ")
	resp := s.toResponse(*run)
	data.Selected = &resp
	s.renderPage(w, r, http.StatusOK, data)
}

func (s *server) handleListRunsJSON(w http.ResponseWriter, r *http.Request) {
	runs, err := s.svc.ListRuns(r.Context(), 20)
	if err != nil {
		s.log().ErrorContext(r.Context(), "failed to list recent proof runs", "error", err)
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"runs": s.toResponses(runs),
	})
}

func (s *server) handleStartRunJSON(w http.ResponseWriter, r *http.Request) {
	wfID, err := s.svc.StartProof(r.Context())
	if err != nil {
		s.log().ErrorContext(r.Context(), "failed to start proof workflow", "error", err)
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{
		"workflowId":    wfID,
		"temporalUiUrl": s.ui.WorkflowURL(wfID),
	})
}

func (s *server) handleRunDetailJSON(w http.ResponseWriter, r *http.Request) {
	wfID := r.PathValue("id")
	run, err := s.svc.GetRun(r.Context(), wfID)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrRunNotFound) {
			status = http.StatusNotFound
		} else {
			s.log().ErrorContext(r.Context(), "failed to load proof run", "workflow_id", wfID, "error", err)
		}
		writeJSONError(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.toResponse(*run))
}

func (s *server) toResponse(run RunSummary) RunResponse {
	return RunResponse{
		RunSummary:    run,
		TemporalUIURL: s.ui.WorkflowURL(run.WorkflowID),
	}
}

func (s *server) toResponses(runs []RunSummary) []RunResponse {
	out := make([]RunResponse, len(runs))
	for i, r := range runs {
		out[i] = s.toResponse(r)
	}
	return out
}

type pageData struct {
	Selected     *RunResponse
	Runs         []RunResponse
	ErrorMessage string
}

func (d pageData) AutoRefresh() bool {
	return d.Selected != nil && d.Selected.IsRunning()
}

func (s *server) renderPage(w http.ResponseWriter, r *http.Request, status int, data pageData) {
	tmpl := s.tmpl
	if tmpl == nil {
		tmpl = pageTemplate
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		s.log().ErrorContext(r.Context(), "failed to render HTML page", "error", err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(buf.Bytes())
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
