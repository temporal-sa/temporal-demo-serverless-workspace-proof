# Temporal Serverless Workspace Proof Demo

Permanent test-only platform check exercising mixed Kubernetes and AWS Lambda compute, `spec.aws` (S3, DynamoDB, Bedrock), `spec.internalRoutes`, and the platform LLM Gateway in a single Temporal workflow. Not a presentation demo.

## Components

- `cmd/web` (`Dockerfile.web`): Kubernetes web UI, JSON API, and internal route endpoint (`/`, `/runs`, `/runs/{id}`, `/api/runs`, `/healthz`, `/internal/proof`). Starts `ProofWorkflow` on the Lambda task queue, displays recent runs, workflow IDs, Temporal UI links (derived strictly from `TEMPORAL_UI_URL` and `TEMPORAL_UI_NAMESPACE`), per-step pass/fail results across all five steps with details/errors, and persisted S3/DynamoDB markers. Serves `GET /internal/proof` for `spec.internalRoutes`, validating `Authorization: Bearer <INTERNAL_API_TOKEN>` with constant-time comparison and failing closed with `401 Unauthorized` when the token is empty or invalid.
- `cmd/k8s-worker` (`Dockerfile.k8s-worker`): Unversioned Crashable Kubernetes worker polling `K8S_TASK_QUEUE` (default `proof-k8s`) for Step 1 (`K8sStorageCheck`).
- `cmd/lambda-worker` (`Dockerfile.lambda-worker`): AWS Lambda Serverless Component worker using `go.temporal.io/sdk/contrib/aws/lambdaworker` polling `LAMBDA_TASK_QUEUE` (default `proof-lambda`) with `VersioningBehaviorPinned`. Hosts `ProofWorkflow` and executes Steps 2–5 (`LambdaStorageCheck`, `BedrockCheck`, `InternalRouteCheck`, `LLMGatewayCheck`).

## Workflow Steps

One `ProofWorkflow` run executes five isolated steps and reports structured pass/fail results for each:

1. **Kubernetes worker S3 & DynamoDB** (`K8sStorageCheck` on `K8S_TASK_QUEUE`): writes and reads back a deterministic marker in S3 and DynamoDB.
2. **Lambda worker S3 & DynamoDB** (`LambdaStorageCheck` on `LAMBDA_TASK_QUEUE`): writes and reads back a deterministic marker in S3 and DynamoDB.
3. **Bedrock Claude Haiku 5.5** (`BedrockCheck` on `LAMBDA_TASK_QUEUE`): invokes Amazon Bedrock `Converse` with `BEDROCK_MODEL_ID` using AWS SDK v2 default credentials and verifies a non-empty assistant response.
4. **Lambda `spec.internalRoutes` HTTPS** (`InternalRouteCheck` on `LAMBDA_TASK_QUEUE`): calls `GET <FIELDKIT_INTERNAL_URL>/internal/proof` with `Authorization: Bearer <INTERNAL_API_TOKEN>` and verifies HTTP 200 and the expected JSON payload.
5. **Lambda LLM Gateway** (`LLMGatewayCheck` on `LAMBDA_TASK_QUEUE`): calls `POST <ANTHROPIC_BASE_URL>/v1/messages` with `x-api-key: <ANTHROPIC_API_KEY>`, `anthropic-version: 2023-06-01`, and `LLM_GATEWAY_MODEL` (`max_tokens: 16`) and verifies HTTP 200 with a non-empty text response.

## Environment Variables

All connection details, task queues, Worker Deployment identity, AWS resource names, internal route credentials, and LLM Gateway settings are read exclusively from platform-injected environment variables:

| Variable | Component(s) | Default / Notes |
|---|---|---|
| `TEMPORAL_ADDRESS` | all | `localhost:7233` |
| `TEMPORAL_NAMESPACE` | all | `default` |
| `TEMPORAL_TLS` | all | TLS enabled when `"true"` or `TEMPORAL_API_KEY` is non-empty |
| `TEMPORAL_API_KEY` | all | Optional (set in Temporal Cloud and Demo Workspace Lambda) |
| `TEMPORAL_UI_URL` | `web` | Optional base URL for Temporal UI workflow links |
| `TEMPORAL_UI_NAMESPACE` | `web` | Falls back to `TEMPORAL_NAMESPACE` |
| `K8S_TASK_QUEUE` | all | `proof-k8s` |
| `LAMBDA_TASK_QUEUE` | all | Falls back to `TEMPORAL_TASK_QUEUE`, then `proof-lambda` |
| `TEMPORAL_WORKER_DEPLOYMENT_NAME` | `lambda-worker` | Falls back to `TEMPORAL_DEPLOYMENT_NAME`, then `lambda-worker` |
| `TEMPORAL_WORKER_BUILD_ID` | `lambda-worker` | `dev` |
| `PROOF_S3_BUCKET` | `k8s-worker`, `lambda-worker` | Required for storage checks |
| `PROOF_DYNAMODB_TABLE` | `k8s-worker`, `lambda-worker` | Required for storage checks (`pk` string hash key) |
| `BEDROCK_MODEL_ID` | `lambda-worker` | Required for Step 3 (e.g., `us.anthropic.claude-haiku-5-5`) |
| `FIELDKIT_INTERNAL_URL` | `lambda-worker` | Required for Step 4 (`spec.internalRoutes` base URL) |
| `INTERNAL_API_TOKEN` | `web`, `lambda-worker` | Required bearer token for `/internal/proof` (never logged or returned) |
| `ANTHROPIC_BASE_URL` | `lambda-worker` | Required for Step 5 (`spec.llm.gateway: platform` base URL) |
| `ANTHROPIC_API_KEY` | `lambda-worker` | Required for Step 5 (never logged or returned) |
| `LLM_GATEWAY_MODEL` | `lambda-worker` | `claude-haiku-5-5` |
| `PORT` | `web` | `8080` |

## Verification

```bash
gofmt -l .
go vet ./...
go test -count=1 -race ./...
docker build --platform linux/amd64 -f Dockerfile.web -t proof-web:local .
docker build --platform linux/amd64 -f Dockerfile.k8s-worker -t proof-k8s-worker:local .
docker build --platform linux/amd64 -f Dockerfile.lambda-worker -t proof-lambda-worker:local .
```
