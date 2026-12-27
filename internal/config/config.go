package config

import (
	"crypto/tls"
	"fmt"
	"net/url"
	"os"
	"strings"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

const (
	DefaultTemporalAddress   = "localhost:7233"
	DefaultTemporalNamespace = "default"
	DefaultK8sTaskQueue      = "proof-k8s"
	DefaultLambdaTaskQueue   = "proof-lambda"
	DefaultDeploymentName    = "lambda-worker"
	DefaultBuildID           = "dev"
)

// Temporal holds Temporal client connection configuration loaded from environment variables.
type Temporal struct {
	Address     string
	Namespace   string
	APIKey      string
	TLSEnabled  bool
	UIURL       string
	UINamespace string
}

// TaskQueues holds the task queue names for the Kubernetes and Lambda workers.
type TaskQueues struct {
	K8s    string
	Lambda string
}

// Storage holds platform-injected AWS S3 and DynamoDB resource names.
type Storage struct {
	S3Bucket      string
	DynamoDBTable string
}

// TemporalFromEnv loads Temporal connection settings from getenv (pass os.Getenv in production).
func TemporalFromEnv(getenv func(string) string) Temporal {
	if getenv == nil {
		getenv = os.Getenv
	}
	address := firstNonEmpty(getenv("TEMPORAL_ADDRESS"), DefaultTemporalAddress)
	namespace := firstNonEmpty(getenv("TEMPORAL_NAMESPACE"), DefaultTemporalNamespace)
	apiKey := strings.TrimSpace(getenv("TEMPORAL_API_KEY"))
	tlsEnv := strings.TrimSpace(getenv("TEMPORAL_TLS"))
	tlsEnabled := strings.EqualFold(tlsEnv, "true") || apiKey != ""

	uiURL := strings.TrimRight(strings.TrimSpace(getenv("TEMPORAL_UI_URL")), "/")
	uiNamespace := firstNonEmpty(getenv("TEMPORAL_UI_NAMESPACE"), namespace)

	return Temporal{
		Address:     address,
		Namespace:   namespace,
		APIKey:      apiKey,
		TLSEnabled:  tlsEnabled,
		UIURL:       uiURL,
		UINamespace: uiNamespace,
	}
}

// ClientOptions builds Temporal Go SDK client.Options for this configuration.
func (t Temporal) ClientOptions() client.Options {
	opts := client.Options{
		HostPort:  t.Address,
		Namespace: t.Namespace,
	}
	if t.APIKey != "" {
		opts.Credentials = client.NewAPIKeyStaticCredentials(t.APIKey)
	}
	if t.TLSEnabled {
		opts.ConnectionOptions = client.ConnectionOptions{
			TLS: &tls.Config{
				MinVersion: tls.VersionTLS12,
			},
		}
	}
	return opts
}

// TaskQueuesFromEnv reads K8S_TASK_QUEUE and LAMBDA_TASK_QUEUE with defaults.
func TaskQueuesFromEnv(getenv func(string) string) TaskQueues {
	if getenv == nil {
		getenv = os.Getenv
	}
	return TaskQueues{
		K8s:    firstNonEmpty(getenv("K8S_TASK_QUEUE"), DefaultK8sTaskQueue),
		Lambda: firstNonEmpty(getenv("LAMBDA_TASK_QUEUE"), DefaultLambdaTaskQueue),
	}
}

// WorkerDeploymentFromEnv reads the Worker Deployment version injected by the platform.
func WorkerDeploymentFromEnv(getenv func(string) string) worker.WorkerDeploymentVersion {
	if getenv == nil {
		getenv = os.Getenv
	}
	return worker.WorkerDeploymentVersion{
		DeploymentName: firstNonEmpty(
			getenv("TEMPORAL_WORKER_DEPLOYMENT_NAME"),
			getenv("TEMPORAL_DEPLOYMENT_NAME"),
			DefaultDeploymentName,
		),
		BuildID: firstNonEmpty(getenv("TEMPORAL_WORKER_BUILD_ID"), DefaultBuildID),
	}
}

// StorageFromEnv reads platform-injected S3 bucket and DynamoDB table environment variables.
func StorageFromEnv(getenv func(string) string) Storage {
	if getenv == nil {
		getenv = os.Getenv
	}
	return Storage{
		S3Bucket:      strings.TrimSpace(getenv("PROOF_S3_BUCKET")),
		DynamoDBTable: strings.TrimSpace(getenv("PROOF_DYNAMODB_TABLE")),
	}
}

// TemporalWorkflowURL constructs a link to a workflow execution using only the
// platform-injected UI base URL and namespace.
func TemporalWorkflowURL(uiURL, uiNamespace, workflowID string) string {
	base := strings.TrimRight(strings.TrimSpace(uiURL), "/")
	ns := strings.TrimSpace(uiNamespace)
	wfID := strings.TrimSpace(workflowID)
	if base == "" || ns == "" || wfID == "" {
		return ""
	}
	return fmt.Sprintf("%s/namespaces/%s/workflows/%s", base, url.PathEscape(ns), url.PathEscape(wfID))
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
