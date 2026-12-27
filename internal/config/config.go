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
	DefaultLLMGatewayModel   = "claude-haiku-5-5"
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

// TemporalUIConfig holds the platform-injected Temporal UI base URL and namespace.
type TemporalUIConfig struct {
	URL       string
	Namespace string
}

// UI returns the Temporal UI link configuration for this Temporal config.
func (t Temporal) UI() TemporalUIConfig {
	return TemporalUIConfig{
		URL:       t.UIURL,
		Namespace: t.UINamespace,
	}
}

// WorkflowURL constructs a link to a workflow execution using only the
// platform-injected UI base URL and namespace.
func (u TemporalUIConfig) WorkflowURL(workflowID string) string {
	base := strings.TrimRight(strings.TrimSpace(u.URL), "/")
	ns := strings.TrimSpace(u.Namespace)
	wfID := strings.TrimSpace(workflowID)
	if base == "" || ns == "" || wfID == "" {
		return ""
	}
	return fmt.Sprintf("%s/namespaces/%s/workflows/%s", base, url.PathEscape(ns), url.PathEscape(wfID))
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

// Bedrock holds platform-injected Amazon Bedrock configuration.
type Bedrock struct {
	ModelID string
}

// InternalRoute holds platform-injected spec.internalRoutes endpoint and bearer token settings.
type InternalRoute struct {
	BaseURL string
	Token   string
}

// LLMGateway holds platform-injected LLM Gateway settings (spec.llm.gateway: platform).
type LLMGateway struct {
	BaseURL string
	APIKey  string
	Model   string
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

// ApplyClientOptions applies connection settings from this configuration onto opts
// without overwriting unrelated fields such as Logger or MetricsHandler.
func (t Temporal) ApplyClientOptions(opts *client.Options) {
	if opts == nil {
		return
	}
	opts.HostPort = t.Address
	opts.Namespace = t.Namespace
	if t.APIKey != "" {
		opts.Credentials = client.NewAPIKeyStaticCredentials(t.APIKey)
	} else {
		opts.Credentials = nil
	}
	if t.TLSEnabled {
		opts.ConnectionOptions.TLS = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	} else {
		opts.ConnectionOptions.TLS = nil
	}
}

// ClientOptions builds Temporal Go SDK client.Options for this configuration.
func (t Temporal) ClientOptions() client.Options {
	var opts client.Options
	t.ApplyClientOptions(&opts)
	return opts
}

// TaskQueuesFromEnv reads K8S_TASK_QUEUE and LAMBDA_TASK_QUEUE (falling back to
// TEMPORAL_TASK_QUEUE for Lambda) with defaults.
func TaskQueuesFromEnv(getenv func(string) string) TaskQueues {
	if getenv == nil {
		getenv = os.Getenv
	}
	return TaskQueues{
		K8s:    firstNonEmpty(getenv("K8S_TASK_QUEUE"), DefaultK8sTaskQueue),
		Lambda: firstNonEmpty(getenv("LAMBDA_TASK_QUEUE"), getenv("TEMPORAL_TASK_QUEUE"), DefaultLambdaTaskQueue),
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

// BedrockFromEnv reads the platform-injected Bedrock model ID environment variable.
func BedrockFromEnv(getenv func(string) string) Bedrock {
	if getenv == nil {
		getenv = os.Getenv
	}
	return Bedrock{
		ModelID: strings.TrimSpace(getenv("BEDROCK_MODEL_ID")),
	}
}

// InternalRouteFromEnv reads FIELDKIT_INTERNAL_URL and INTERNAL_API_TOKEN from the environment.
func InternalRouteFromEnv(getenv func(string) string) InternalRoute {
	if getenv == nil {
		getenv = os.Getenv
	}
	return InternalRoute{
		BaseURL: strings.TrimRight(strings.TrimSpace(getenv("FIELDKIT_INTERNAL_URL")), "/"),
		Token:   strings.TrimSpace(getenv("INTERNAL_API_TOKEN")),
	}
}

// LLMGatewayFromEnv reads ANTHROPIC_BASE_URL, ANTHROPIC_API_KEY, and LLM_GATEWAY_MODEL.
func LLMGatewayFromEnv(getenv func(string) string) LLMGateway {
	if getenv == nil {
		getenv = os.Getenv
	}
	return LLMGateway{
		BaseURL: strings.TrimRight(strings.TrimSpace(getenv("ANTHROPIC_BASE_URL")), "/"),
		APIKey:  strings.TrimSpace(getenv("ANTHROPIC_API_KEY")),
		Model:   firstNonEmpty(getenv("LLM_GATEWAY_MODEL"), DefaultLLMGatewayModel),
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
