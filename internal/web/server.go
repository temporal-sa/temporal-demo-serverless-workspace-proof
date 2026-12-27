package web

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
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

// RunResponse augments RunSummary with the platform-derived Temporal UI link.
type RunResponse struct {
	RunSummary
	TemporalUIURL string `json:"temporalUiUrl,omitempty"`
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
	uiURL         string
	uiNamespace   string
	internalToken string
}

// NewHandler builds the HTTP handler for the proof demo web UI, JSON API, and internalRoutes endpoint.
func NewHandler(svc WorkflowService, uiURL, uiNamespace, internalToken string) http.Handler {
	return NewMux(svc, uiURL, uiNamespace, internalToken)
}

// NewMux builds the *http.ServeMux for the proof demo web UI, JSON API, and /internal/proof.
func NewMux(svc WorkflowService, uiURL, uiNamespace, internalToken string) *http.ServeMux {
	s := &server{
		svc:           svc,
		uiURL:         strings.TrimSpace(uiURL),
		uiNamespace:   strings.TrimSpace(uiNamespace),
		internalToken: strings.TrimSpace(internalToken),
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
		s.renderPage(w, http.StatusInternalServerError, pageData{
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
	if listErr != nil {
		data.ErrorMessage = "Failed to list recent proof runs: " + listErr.Error()
	}
	if len(runs) > 0 {
		selected, err := s.svc.GetRun(r.Context(), runs[0].WorkflowID)
		if err == nil {
			resp := s.toResponse(*selected)
			data.Selected = &resp
		} else {
			resp := s.toResponse(runs[0])
			data.Selected = &resp
		}
	}
	s.renderPage(w, http.StatusOK, data)
}

func (s *server) handleRunDetailHTML(w http.ResponseWriter, r *http.Request) {
	wfID := r.PathValue("id")
	runs, listErr := s.svc.ListRuns(r.Context(), 20)
	data := pageData{
		Runs: s.toResponses(runs),
	}
	if listErr != nil {
		data.ErrorMessage = "Failed to list recent proof runs: " + listErr.Error()
	}

	run, err := s.svc.GetRun(r.Context(), wfID)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrRunNotFound) {
			status = http.StatusNotFound
		}
		data.ErrorMessage = "Could not load workflow " + wfID + ": " + err.Error()
		s.renderPage(w, status, data)
		return
	}

	resp := s.toResponse(*run)
	data.Selected = &resp
	s.renderPage(w, http.StatusOK, data)
}

func (s *server) handleListRunsJSON(w http.ResponseWriter, r *http.Request) {
	runs, err := s.svc.ListRuns(r.Context(), 20)
	if err != nil {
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
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{
		"workflowId":    wfID,
		"temporalUiUrl": config.TemporalWorkflowURL(s.uiURL, s.uiNamespace, wfID),
	})
}

func (s *server) handleRunDetailJSON(w http.ResponseWriter, r *http.Request) {
	wfID := r.PathValue("id")
	run, err := s.svc.GetRun(r.Context(), wfID)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrRunNotFound) {
			status = http.StatusNotFound
		}
		writeJSONError(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.toResponse(*run))
}

func (s *server) toResponse(run RunSummary) RunResponse {
	return RunResponse{
		RunSummary:    run,
		TemporalUIURL: config.TemporalWorkflowURL(s.uiURL, s.uiNamespace, run.WorkflowID),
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
	return d.Selected != nil && strings.EqualFold(d.Selected.Status, "RUNNING")
}

func (s *server) renderPage(w http.ResponseWriter, status int, data pageData) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_ = pageTemplate.Execute(w, data)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

type kvPair struct {
	Key   string
	Value string
}

var templateFuncs = template.FuncMap{
	"formatTime": func(t time.Time) string {
		if t.IsZero() {
			return "-"
		}
		return t.UTC().Format("2006-01-02 15:04:05 UTC")
	},
	"overallBadge": func(r RunResponse) string {
		if strings.EqualFold(r.Status, "RUNNING") {
			return "RUNNING"
		}
		if r.Report != nil {
			if r.Report.Passed {
				return "PASS"
			}
			return "FAIL"
		}
		return r.Status
	},
	"overallClass": func(r RunResponse) string {
		if strings.EqualFold(r.Status, "RUNNING") {
			return "badge-running"
		}
		if r.Report != nil {
			if r.Report.Passed {
				return "badge-pass"
			}
			return "badge-fail"
		}
		return "badge-neutral"
	},
	"sortedMetadata": func(m map[string]string) []kvPair {
		if len(m) == 0 {
			return nil
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([]kvPair, 0, len(keys))
		for _, k := range keys {
			out = append(out, kvPair{Key: k, Value: m[k]})
		}
		return out
	},
	"hasMarkers": func(report *proof.ProofReport) bool {
		if report == nil {
			return false
		}
		for _, step := range report.Steps {
			if step.Markers != nil && (step.Markers.S3 != nil || step.Markers.DynamoDB != nil) {
				return true
			}
		}
		return false
	},
	"stepSummary": func(report *proof.ProofReport) string {
		if report == nil || len(report.Steps) == 0 {
			return ""
		}
		passed := 0
		for _, step := range report.Steps {
			if step.Passed {
				passed++
			}
		}
		return fmt.Sprintf("%d/%d steps passed", passed, len(report.Steps))
	},
	"stepNum": func(idx int) int {
		return idx + 1
	},
}

var pageTemplate = template.Must(template.New("index").Funcs(templateFuncs).Parse(`<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  {{if .AutoRefresh}}<meta http-equiv="refresh" content="3">{{end}}
  <title>Serverless Workspace Proof</title>
  <style>
    :root {
      color-scheme: light dark;
      --bg: #0f172a;
      --surface: #1e293b;
      --border: #334155;
      --text: #f8fafc;
      --muted: #94a3b8;
      --pass: #16a34a;
      --fail: #dc2626;
      --running: #2563eb;
      --accent: #38bdf8;
    }
    @media (prefers-color-scheme: light) {
      :root {
        --bg: #f8fafc;
        --surface: #ffffff;
        --border: #cbd5e1;
        --text: #0f172a;
        --muted: #475569;
        --accent: #0284c7;
      }
    }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      margin: 0;
      padding: 24px;
      line-height: 1.5;
    }
    .container { max-width: 1040px; margin: 0 auto; }
    header {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 16px;
      margin-bottom: 24px;
      padding-bottom: 16px;
      border-bottom: 1px solid var(--border);
    }
    h1 { margin: 0; font-size: 1.5rem; }
    h2 { margin: 0 0 12px 0; font-size: 1.125rem; }
    .subtitle { margin: 4px 0 0 0; color: var(--muted); font-size: 0.9rem; }
    .btn {
      background: var(--running);
      color: #fff;
      border: 0;
      border-radius: 6px;
      padding: 10px 18px;
      font-size: 0.95rem;
      font-weight: 600;
      cursor: pointer;
    }
    .btn:hover { opacity: 0.92; }
    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 18px 20px;
      margin-bottom: 20px;
    }
    .error-banner {
      border-color: var(--fail);
      color: #fecaca;
      background: rgba(220, 38, 38, 0.15);
    }
    @media (prefers-color-scheme: light) {
      .error-banner { color: #991b1b; }
    }
    .badge {
      display: inline-block;
      padding: 2px 10px;
      border-radius: 999px;
      font-size: 0.78rem;
      font-weight: 700;
      letter-spacing: 0.03em;
      color: #fff;
    }
    .badge-pass { background: var(--pass); }
    .badge-fail { background: var(--fail); }
    .badge-running { background: var(--running); }
    .badge-neutral { background: #64748b; }
    .meta-row {
      display: flex;
      flex-wrap: wrap;
      gap: 20px;
      margin-bottom: 16px;
      font-size: 0.9rem;
    }
    .meta-label { color: var(--muted); display: block; font-size: 0.78rem; }
    code {
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      font-size: 0.85em;
      word-break: break-all;
    }
    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 0.9rem;
    }
    th, td {
      text-align: left;
      padding: 10px 12px;
      border-bottom: 1px solid var(--border);
      vertical-align: top;
    }
    th { color: var(--muted); font-weight: 600; font-size: 0.8rem; text-transform: uppercase; }
    a { color: var(--accent); text-decoration: none; }
    a:hover { text-decoration: underline; }
    .step-error { color: #f87171; margin-top: 4px; }
    @media (prefers-color-scheme: light) {
      .step-error { color: #b91c1c; }
    }
    .muted { color: var(--muted); }
    .marker-list { margin: 0; padding-left: 0; list-style: none; }
    .marker-list li { margin-bottom: 4px; }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <h1>Serverless Workspace Proof</h1>
        <p class="subtitle">Permanent platform check for mixed Kubernetes and AWS Lambda compute, spec.aws (S3, DynamoDB, Bedrock), spec.internalRoutes, and LLM Gateway.</p>
      </div>
      <form method="post" action="/runs">
        <button class="btn" type="submit">Run Proof Workflow</button>
      </form>
    </header>

    {{if .ErrorMessage}}
    <div class="card error-banner">{{.ErrorMessage}}</div>
    {{end}}

    {{if .Selected}}
    {{$sel := .Selected}}
    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; gap:12px; margin-bottom:14px;">
        <h2>Workflow Run{{if and $sel.Report (gt (len $sel.Report.Steps) 0)}} <span class="muted" style="font-weight:400; font-size:0.9rem;">({{stepSummary $sel.Report}})</span>{{end}}</h2>
        <span class="badge {{overallClass $sel}}">{{overallBadge $sel}}</span>
      </div>
      <div class="meta-row">
        <div>
          <span class="meta-label">Workflow ID</span>
          <code>{{$sel.WorkflowID}}</code>
        </div>
        <div>
          <span class="meta-label">Temporal Status</span>
          <span>{{$sel.Status}}</span>
        </div>
        <div>
          <span class="meta-label">Started</span>
          <span>{{formatTime $sel.StartTime}}</span>
        </div>
        {{if $sel.TemporalUIURL}}
        <div>
          <span class="meta-label">Temporal UI</span>
          <a href="{{$sel.TemporalUIURL}}" target="_blank" rel="noopener noreferrer">Open in Temporal UI</a>
        </div>
        {{end}}
      </div>

      {{if eq $sel.Status "RUNNING"}}
      <p class="muted">
        Proof workflow is currently executing (page refreshes automatically every 3 seconds). If the Kubernetes worker is stopped, Step 1 waits until workers are started again.
      </p>
      {{end}}

      {{if and $sel.Report (gt (len $sel.Report.Steps) 0)}}
      <table>
        <thead>
          <tr>
            <th>#</th>
            <th>Step</th>
            <th>Worker</th>
            <th>Status</th>
            <th>Duration</th>
            <th>Details / Error</th>
          </tr>
        </thead>
        <tbody>
          {{range $idx, $step := $sel.Report.Steps}}
          <tr>
            <td class="muted">{{stepNum $idx}}</td>
            <td><strong>{{$step.Name}}</strong><br><code class="muted">{{$step.ID}}</code></td>
            <td><code>{{$step.Worker}}</code></td>
            <td>
              {{if $step.Passed}}
              <span class="badge badge-pass">PASS</span>
              {{else}}
              <span class="badge badge-fail">FAIL</span>
              {{end}}
            </td>
            <td>{{if $step.Duration}}{{$step.Duration}}{{else}}-{{end}}</td>
            <td>
              {{if $step.Detail}}<div>{{$step.Detail}}</div>{{end}}
              {{if $step.Error}}<div class="step-error"><code>{{$step.Error}}</code></div>{{end}}
              {{range sortedMetadata $step.Metadata}}
              <div class="muted"><strong>{{.Key}}:</strong> <code>{{.Value}}</code></div>
              {{end}}
            </td>
          </tr>
          {{end}}
        </tbody>
      </table>

      {{if hasMarkers $sel.Report}}
      <div style="margin-top:20px;">
        <h2>Persisted Storage Markers</h2>
        <table>
          <thead>
            <tr>
              <th>Worker</th>
              <th>S3 Object (Bucket / Key)</th>
              <th>DynamoDB Item (Table / PK)</th>
              <th>Marker Value</th>
            </tr>
          </thead>
          <tbody>
            {{range $sel.Report.Steps}}
              {{if .Markers}}
              <tr>
                <td><code>{{.Worker}}</code></td>
                <td>
                  {{if .Markers.S3}}
                  <ul class="marker-list">
                    <li><span class="muted">Bucket:</span> <code>{{.Markers.S3.Bucket}}</code></li>
                    <li><span class="muted">Key:</span> <code>{{.Markers.S3.Key}}</code></li>
                  </ul>
                  {{else}}-{{end}}
                </td>
                <td>
                  {{if .Markers.DynamoDB}}
                  <ul class="marker-list">
                    <li><span class="muted">Table:</span> <code>{{.Markers.DynamoDB.Table}}</code></li>
                    <li><span class="muted">PK:</span> <code>{{.Markers.DynamoDB.PK}}</code></li>
                  </ul>
                  {{else}}-{{end}}
                </td>
                <td>
                  {{if .Markers.S3}}<code>{{.Markers.S3.Value}}</code>
                  {{else if .Markers.DynamoDB}}<code>{{.Markers.DynamoDB.Value}}</code>
                  {{else}}-{{end}}
                </td>
              </tr>
              {{end}}
            {{end}}
          </tbody>
        </table>
      </div>
      {{end}}
      {{else if ne $sel.Status "RUNNING"}}
      <p class="muted">
        No structured proof report recorded for this execution yet.
      </p>
      {{end}}
    </div>
    {{end}}

    <div class="card">
      <h2>Recent Proof Runs</h2>
      {{if .Runs}}
      <table>
        <thead>
          <tr>
            <th>Workflow ID</th>
            <th>Result</th>
            <th>Temporal Status</th>
            <th>Started</th>
            <th>Links</th>
          </tr>
        </thead>
        <tbody>
          {{range .Runs}}
          <tr>
            <td><a href="/runs/{{.WorkflowID}}"><code>{{.WorkflowID}}</code></a></td>
            <td><span class="badge {{overallClass .}}">{{overallBadge .}}</span></td>
            <td>{{.Status}}</td>
            <td>{{formatTime .StartTime}}</td>
            <td>
              <a href="/runs/{{.WorkflowID}}">Inspect</a>
              {{if .TemporalUIURL}}
              &middot; <a href="{{.TemporalUIURL}}" target="_blank" rel="noopener noreferrer">Temporal UI</a>
              {{end}}
            </td>
          </tr>
          {{end}}
        </tbody>
      </table>
      {{else}}
      <p class="muted">No proof workflow runs yet. Click <strong>Run Proof Workflow</strong> to execute all checks.</p>
      {{end}}
    </div>
  </div>
</body>
</html>
`))
