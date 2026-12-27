package proof

import "time"

const (
	WorkflowName     = "ProofWorkflow"
	WorkflowIDPrefix = "proof-"
	QueryStatus      = "proof-status"
	TotalSteps       = 5

	WorkerK8s    = "k8s-worker"
	WorkerLambda = "lambda-worker"

	StepK8sStorage    = "k8s-storage"
	StepLambdaStorage = "lambda-storage"
	StepBedrock       = "bedrock"
	StepInternalRoute = "internal-route"
	StepLLMGateway    = "llm-gateway"

	ActivityK8sStorage    = "K8sStorageCheck"
	ActivityLambdaStorage = "LambdaStorageCheck"
	ActivityBedrock       = "BedrockCheck"
	ActivityInternalRoute = "InternalRouteCheck"
	ActivityLLMGateway    = "LLMGatewayCheck"
)

// ProofInput configures a single proof workflow execution.
type ProofInput struct {
	RunID           string `json:"runId,omitempty"`
	K8sTaskQueue    string `json:"k8sTaskQueue,omitempty"`
	LambdaTaskQueue string `json:"lambdaTaskQueue,omitempty"`
}

// StorageCheckInput is the activity input for S3 and DynamoDB write/read verification.
type StorageCheckInput struct {
	RunID string `json:"runId"`
}

// BedrockCheckInput is the activity input for Amazon Bedrock Converse verification.
type BedrockCheckInput struct {
	RunID string `json:"runId"`
}

// InternalRouteCheckInput is the activity input for spec.internalRoutes HTTPS verification.
type InternalRouteCheckInput struct {
	RunID string `json:"runId"`
}

// LLMGatewayCheckInput is the activity input for platform LLM Gateway verification.
type LLMGatewayCheckInput struct {
	RunID string `json:"runId"`
}

// S3Marker identifies an S3 object written and read back during a proof step.
type S3Marker struct {
	Bucket string `json:"bucket"`
	Key    string `json:"key"`
	Value  string `json:"value"`
}

// DynamoDBMarker identifies a DynamoDB item written and read back during a proof step.
type DynamoDBMarker struct {
	Table string `json:"table"`
	PK    string `json:"pk"`
	Value string `json:"value"`
}

// StorageMarkers holds the persisted S3 and DynamoDB markers written by a storage check step.
type StorageMarkers struct {
	S3       *S3Marker       `json:"s3,omitempty"`
	DynamoDB *DynamoDBMarker `json:"dynamodb,omitempty"`
}

// StepResult captures the outcome of a single proof step.
type StepResult struct {
	ID       string            `json:"id"`
	Name     string            `json:"name"`
	Worker   string            `json:"worker"`
	Passed   bool              `json:"passed"`
	Detail   string            `json:"detail,omitempty"`
	Error    string            `json:"error,omitempty"`
	Duration string            `json:"duration,omitempty"`
	Markers  *StorageMarkers   `json:"markers,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// ProofReport is the structured result of a ProofWorkflow execution.
type ProofReport struct {
	RunID       string       `json:"runId"`
	WorkflowID  string       `json:"workflowId"`
	Passed      bool         `json:"passed"`
	StartedAt   time.Time    `json:"startedAt"`
	CompletedAt time.Time    `json:"completedAt"`
	Steps       []StepResult `json:"steps"`
}
