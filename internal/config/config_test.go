package config_test

import (
	"crypto/tls"
	"log/slog"
	"testing"

	"go.temporal.io/sdk/client"
	sdklog "go.temporal.io/sdk/log"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
)

func mapLookup(values map[string]string) func(string) string {
	return func(key string) string {
		return values[key]
	}
}

func TestTemporalConfig_DefaultsAndLocalPlaintext(t *testing.T) {
	cfg := config.TemporalFromEnv(mapLookup(nil))

	if cfg.Address != "localhost:7233" {
		t.Fatalf("Address = %q, want localhost:7233", cfg.Address)
	}
	if cfg.Namespace != "default" {
		t.Fatalf("Namespace = %q, want default", cfg.Namespace)
	}
	if cfg.TLSEnabled {
		t.Fatal("TLSEnabled = true, want false for local default")
	}

	opts := cfg.ClientOptions()
	if opts.HostPort != "localhost:7233" {
		t.Fatalf("HostPort = %q, want localhost:7233", opts.HostPort)
	}
	if opts.Namespace != "default" {
		t.Fatalf("Namespace = %q, want default", opts.Namespace)
	}
	if opts.Credentials != nil {
		t.Fatal("Credentials != nil, want nil when API key is empty")
	}
	if opts.ConnectionOptions.TLS != nil {
		t.Fatal("TLS != nil, want nil for local plaintext")
	}
}

func TestTemporalConfig_WorkspaceK8sPlaintext(t *testing.T) {
	// Demo Workspace Kubernetes pod connects to in-cluster temporal-dev-server over plaintext.
	cfg := config.TemporalFromEnv(mapLookup(map[string]string{
		"TEMPORAL_ADDRESS":   "temporal-dev-server.ws-123.svc.cluster.local:7233",
		"TEMPORAL_NAMESPACE": "ws-ns",
		"TEMPORAL_TLS":       "false",
	}))

	opts := cfg.ClientOptions()
	if opts.HostPort != "temporal-dev-server.ws-123.svc.cluster.local:7233" {
		t.Fatalf("HostPort = %q", opts.HostPort)
	}
	if opts.Namespace != "ws-ns" {
		t.Fatalf("Namespace = %q", opts.Namespace)
	}
	if opts.ConnectionOptions.TLS != nil {
		t.Fatal("TLS != nil, want nil when TEMPORAL_TLS=false and TEMPORAL_API_KEY is empty")
	}
	if opts.Credentials != nil {
		t.Fatal("Credentials != nil, want nil")
	}
}

func TestTemporalConfig_CloudAndWorkspaceLambdaTLSWithAPIKey(t *testing.T) {
	// Shared demo (Temporal Cloud) and Demo Workspace Lambda (internal NLB :443) both use TLS + API key.
	cfg := config.TemporalFromEnv(mapLookup(map[string]string{
		"TEMPORAL_ADDRESS":   "clone.temporal.internal.test.tmprl-demo.cloud:443",
		"TEMPORAL_NAMESPACE": "ws-ns",
		"TEMPORAL_TLS":       "true",
		"TEMPORAL_API_KEY":   "secret-token",
	}))

	opts := cfg.ClientOptions()
	if opts.HostPort != "clone.temporal.internal.test.tmprl-demo.cloud:443" {
		t.Fatalf("HostPort = %q", opts.HostPort)
	}
	if opts.Credentials == nil {
		t.Fatal("Credentials = nil, want API key credentials")
	}
	if opts.ConnectionOptions.TLS == nil {
		t.Fatal("TLS = nil, want TLS config")
	}
	if opts.ConnectionOptions.TLS.MinVersion != tls.VersionTLS12 {
		t.Fatalf("TLS MinVersion = %v, want TLS 1.2", opts.ConnectionOptions.TLS.MinVersion)
	}
}

func TestTemporalConfig_APIKeyImplicitlyEnablesTLS(t *testing.T) {
	cfg := config.TemporalFromEnv(mapLookup(map[string]string{
		"TEMPORAL_ADDRESS": "ns.acct.tmprl.cloud:7233",
		"TEMPORAL_API_KEY": "api-key",
	}))

	opts := cfg.ClientOptions()
	if opts.ConnectionOptions.TLS == nil {
		t.Fatal("TLS = nil, want TLS enabled when TEMPORAL_API_KEY is set")
	}
}

func TestTemporalConfig_ApplyClientOptionsPreservesExistingFields(t *testing.T) {
	cfg := config.TemporalFromEnv(mapLookup(map[string]string{
		"TEMPORAL_ADDRESS":   "clone.temporal.internal.test.tmprl-demo.cloud:443",
		"TEMPORAL_NAMESPACE": "ws-ns",
		"TEMPORAL_TLS":       "true",
		"TEMPORAL_API_KEY":   "secret-token",
	}))

	logger := sdklog.NewStructuredLogger(slog.Default())
	opts := client.Options{
		Logger:   logger,
		Identity: "lambda-worker-preset",
	}

	cfg.ApplyClientOptions(&opts)

	if opts.Logger != logger {
		t.Fatal("ApplyClientOptions clobbered pre-populated Logger")
	}
	if opts.Identity != "lambda-worker-preset" {
		t.Fatalf("ApplyClientOptions clobbered Identity: got %q", opts.Identity)
	}
	if opts.HostPort != "clone.temporal.internal.test.tmprl-demo.cloud:443" {
		t.Fatalf("HostPort = %q", opts.HostPort)
	}
	if opts.Namespace != "ws-ns" {
		t.Fatalf("Namespace = %q", opts.Namespace)
	}
	if opts.Credentials == nil {
		t.Fatal("Credentials = nil, want API key credentials")
	}
	if opts.ConnectionOptions.TLS == nil || opts.ConnectionOptions.TLS.MinVersion != tls.VersionTLS12 {
		t.Fatalf("TLS = %+v, want TLS 1.2", opts.ConnectionOptions.TLS)
	}
}

func TestTaskQueuesFromEnv(t *testing.T) {
	defaults := config.TaskQueuesFromEnv(mapLookup(nil))
	if defaults.K8s != "proof-k8s" {
		t.Fatalf("default K8s = %q, want proof-k8s", defaults.K8s)
	}
	if defaults.Lambda != "proof-lambda" {
		t.Fatalf("default Lambda = %q, want proof-lambda", defaults.Lambda)
	}

	temporalFallback := config.TaskQueuesFromEnv(mapLookup(map[string]string{
		"TEMPORAL_TASK_QUEUE": "platform-injected-queue",
	}))
	if temporalFallback.Lambda != "platform-injected-queue" {
		t.Fatalf("Lambda with TEMPORAL_TASK_QUEUE fallback = %q, want platform-injected-queue", temporalFallback.Lambda)
	}

	custom := config.TaskQueuesFromEnv(mapLookup(map[string]string{
		"K8S_TASK_QUEUE":      "custom-k8s",
		"LAMBDA_TASK_QUEUE":   "custom-lambda",
		"TEMPORAL_TASK_QUEUE": "ignored-when-lambda-queue-set",
	}))
	if custom.K8s != "custom-k8s" || custom.Lambda != "custom-lambda" {
		t.Fatalf("custom = %+v", custom)
	}
}

func TestWorkerDeploymentFromEnv(t *testing.T) {
	// Primary platform env vars.
	v := config.WorkerDeploymentFromEnv(mapLookup(map[string]string{
		"TEMPORAL_WORKER_DEPLOYMENT_NAME": "lambda-worker",
		"TEMPORAL_DEPLOYMENT_NAME":        "ignored-fallback",
		"TEMPORAL_WORKER_BUILD_ID":        "ws-1234abcd",
	}))
	if v.DeploymentName != "lambda-worker" || v.BuildID != "ws-1234abcd" {
		t.Fatalf("got %+v, want lambda-worker / ws-1234abcd", v)
	}

	// Fallback to TEMPORAL_DEPLOYMENT_NAME.
	vFallback := config.WorkerDeploymentFromEnv(mapLookup(map[string]string{
		"TEMPORAL_DEPLOYMENT_NAME": "proof-lambda-deploy",
		"TEMPORAL_WORKER_BUILD_ID": "v42",
	}))
	if vFallback.DeploymentName != "proof-lambda-deploy" || vFallback.BuildID != "v42" {
		t.Fatalf("got %+v, want proof-lambda-deploy / v42", vFallback)
	}

	// Local dev defaults.
	vDefault := config.WorkerDeploymentFromEnv(mapLookup(nil))
	if vDefault.DeploymentName == "" || vDefault.BuildID == "" {
		t.Fatalf("defaults should be non-empty, got %+v", vDefault)
	}
}

func TestStorageFromEnv(t *testing.T) {
	cfg := config.StorageFromEnv(mapLookup(map[string]string{
		"PROOF_S3_BUCKET":      "fieldkit-test-proof-bucket",
		"PROOF_DYNAMODB_TABLE": "fieldkit-test-proof-table",
	}))
	if cfg.S3Bucket != "fieldkit-test-proof-bucket" {
		t.Fatalf("S3Bucket = %q", cfg.S3Bucket)
	}
	if cfg.DynamoDBTable != "fieldkit-test-proof-table" {
		t.Fatalf("DynamoDBTable = %q", cfg.DynamoDBTable)
	}
}

func TestBedrockFromEnv(t *testing.T) {
	cfg := config.BedrockFromEnv(mapLookup(map[string]string{
		"BEDROCK_MODEL_ID": "  us.anthropic.claude-haiku-5-5  ",
	}))
	if cfg.ModelID != "us.anthropic.claude-haiku-5-5" {
		t.Fatalf("ModelID = %q, want us.anthropic.claude-haiku-5-5", cfg.ModelID)
	}
}

func TestInternalRouteFromEnv(t *testing.T) {
	cfg := config.InternalRouteFromEnv(mapLookup(map[string]string{
		"FIELDKIT_INTERNAL_URL": "https://workspace-abc.internal.test.tmprl-demo.cloud/",
		"INTERNAL_API_TOKEN":    "tok-123",
	}))
	if cfg.BaseURL != "https://workspace-abc.internal.test.tmprl-demo.cloud" {
		t.Fatalf("BaseURL = %q, want trailing slash trimmed", cfg.BaseURL)
	}
	if cfg.Token != "tok-123" {
		t.Fatalf("Token = %q, want tok-123", cfg.Token)
	}
}

func TestLLMGatewayFromEnv(t *testing.T) {
	defaults := config.LLMGatewayFromEnv(mapLookup(map[string]string{
		"ANTHROPIC_BASE_URL": "https://llm-gateway.internal.test.tmprl-demo.cloud/",
		"ANTHROPIC_API_KEY":  "jwt-key",
	}))
	if defaults.BaseURL != "https://llm-gateway.internal.test.tmprl-demo.cloud" {
		t.Fatalf("BaseURL = %q, want trailing slash trimmed", defaults.BaseURL)
	}
	if defaults.APIKey != "jwt-key" {
		t.Fatalf("APIKey = %q, want jwt-key", defaults.APIKey)
	}
	if defaults.Model != "claude-haiku-5-5" {
		t.Fatalf("default Model = %q, want claude-haiku-5-5", defaults.Model)
	}

	custom := config.LLMGatewayFromEnv(mapLookup(map[string]string{
		"ANTHROPIC_BASE_URL": "https://llm-gateway.internal.test.tmprl-demo.cloud",
		"ANTHROPIC_API_KEY":  "jwt-key",
		"LLM_GATEWAY_MODEL":  "claude-sonnet-4-5",
	}))
	if custom.Model != "claude-sonnet-4-5" {
		t.Fatalf("custom Model = %q, want claude-sonnet-4-5", custom.Model)
	}
}

func TestTemporalWorkflowURL(t *testing.T) {
	tests := []struct {
		name       string
		uiURL      string
		namespace  string
		workflowID string
		want       string
	}{
		{
			name:       "shared demo cloud URL",
			uiURL:      "https://cloud.temporal.io/",
			namespace:  "proof-ns.sdvdw",
			workflowID: "proof-20261227-abcd1234",
			want:       "https://cloud.temporal.io/namespaces/proof-ns.sdvdw/workflows/proof-20261227-abcd1234",
		},
		{
			name:       "demo workspace UI URL",
			uiURL:      "https://ws-abc.test.tmprl-demo.cloud/_temporal",
			namespace:  "ws-proof",
			workflowID: "proof-123",
			want:       "https://ws-abc.test.tmprl-demo.cloud/_temporal/namespaces/ws-proof/workflows/proof-123",
		},
		{
			name:       "empty ui URL returns empty",
			uiURL:      "",
			namespace:  "default",
			workflowID: "proof-123",
			want:       "",
		},
		{
			name:       "empty workflow ID returns empty",
			uiURL:      "https://cloud.temporal.io",
			namespace:  "default",
			workflowID: "",
			want:       "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			uiCfg := config.TemporalUIConfig{
				URL:       tc.uiURL,
				Namespace: tc.namespace,
			}
			got := uiCfg.WorkflowURL(tc.workflowID)
			if got != tc.want {
				t.Fatalf("WorkflowURL() = %q, want %q", got, tc.want)
			}
		})
	}
}
