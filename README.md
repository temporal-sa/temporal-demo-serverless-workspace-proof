# Temporal Serverless Workspace Proof Demo

Permanent test-only platform check exercising mixed Kubernetes and AWS Lambda compute, `spec.aws` (S3, DynamoDB, Bedrock), `spec.internalRoutes`, and the platform LLM Gateway in a single Temporal workflow. Not a presentation demo.

## Components

- `cmd/web` (`Dockerfile.web`): Kubernetes web UI and JSON API (`/`, `/runs`, `/runs/{id}`, `/api/runs`, `/healthz`). Starts `ProofWorkflow` on the Lambda task queue and displays recent runs, workflow IDs, Temporal UI links (derived strictly from `TEMPORAL_UI_URL` and `TEMPORAL_UI_NAMESPACE`), per-step pass/fail results with errors, and persisted S3/DynamoDB markers.
- `cmd/k8s-worker` (`Dockerfile.k8s-worker`): Unversioned Crashable Kubernetes worker polling `K8S_TASK_QUEUE` (default `proof-k8s`) for Step 1 (`K8sStorageCheck`).
- `cmd/lambda-worker` (`Dockerfile.lambda-worker`): AWS Lambda Serverless Component worker using `go.temporal.io/sdk/contrib/aws/lambdaworker` polling `LAMBDA_TASK_QUEUE` (default `proof-lambda`) with `VersioningBehaviorPinned`. Hosts `ProofWorkflow` and executes Step 2 (`LambdaStorageCheck`).

## Environment Variables

All connection details, task queues, Worker Deployment identity, and AWS resource names are read exclusively from platform-injected environment variables:

| Variable | Component(s) | Default / Notes |
|---|---|---|
| `TEMPORAL_ADDRESS` | all | `localhost:7233` |
| `TEMPORAL_NAMESPACE` | all | `default` |
| `TEMPORAL_TLS` | all | TLS enabled when `"true"` or `TEMPORAL_API_KEY` is non-empty |
| `TEMPORAL_API_KEY` | all | Optional (set in Temporal Cloud and Demo Workspace Lambda) |
| `TEMPORAL_UI_URL` | `web` | Optional base URL for Temporal UI workflow links |
| `TEMPORAL_UI_NAMESPACE` | `web` | Falls back to `TEMPORAL_NAMESPACE` |
| `K8S_TASK_QUEUE` | all | `proof-k8s` |
| `LAMBDA_TASK_QUEUE` | all | `proof-lambda` |
| `TEMPORAL_WORKER_DEPLOYMENT_NAME` | `lambda-worker` | Falls back to `TEMPORAL_DEPLOYMENT_NAME`, then `lambda-worker` |
| `TEMPORAL_WORKER_BUILD_ID` | `lambda-worker` | `dev` |
| `PROOF_S3_BUCKET` | `k8s-worker`, `lambda-worker` | Required for storage checks |
| `PROOF_DYNAMODB_TABLE` | `k8s-worker`, `lambda-worker` | Required for storage checks (`pk` string hash key) |
| `PORT` | `web` | `8080` |

## Verification

```bash
go vet ./...
go test -race ./...
docker build -f Dockerfile.web -t proof-web:local .
docker build -f Dockerfile.k8s-worker -t proof-k8s-worker:local .
docker build -f Dockerfile.lambda-worker -t proof-lambda-worker:local .
```
