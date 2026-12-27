package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/contrib/aws/lambdaworker"
	"go.temporal.io/sdk/workflow"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
)

func main() {
	temporalCfg := config.TemporalFromEnv(os.Getenv)
	queues := config.TaskQueuesFromEnv(os.Getenv)
	version := config.WorkerDeploymentFromEnv(os.Getenv)
	storageCfg := config.StorageFromEnv(os.Getenv)
	bedrockCfg := config.BedrockFromEnv(os.Getenv)
	internalCfg := config.InternalRouteFromEnv(os.Getenv)
	llmCfg := config.LLMGatewayFromEnv(os.Getenv)

	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background())
	if err != nil {
		log.Fatalf("load AWS config: %v", err)
	}

	s3Client := s3.NewFromConfig(awsCfg)
	ddbClient := dynamodb.NewFromConfig(awsCfg)
	bedrockClient := bedrockruntime.NewFromConfig(awsCfg)
	httpClient := &http.Client{Timeout: 20 * time.Second}

	storageAct := proof.NewStorageActivities(s3Client, ddbClient, storageCfg.S3Bucket, storageCfg.DynamoDBTable, proof.WorkerLambda)
	bedrockAct := proof.NewBedrockActivities(bedrockClient, bedrockCfg.ModelID)
	internalAct := proof.NewInternalRouteActivities(httpClient, internalCfg.BaseURL, internalCfg.Token)
	llmAct := proof.NewLLMGatewayActivities(httpClient, llmCfg.BaseURL, llmCfg.APIKey, llmCfg.Model)

	log.Printf("starting lambda-worker (deployment=%s build_id=%s task_queue=%s temporal=%s namespace=%s tls=%t bedrock_model=%s internal_url=%s llm_gateway_url=%s llm_gateway_model=%s)",
		version.DeploymentName, version.BuildID, queues.Lambda, temporalCfg.Address, temporalCfg.Namespace, temporalCfg.TLSEnabled,
		bedrockCfg.ModelID, internalCfg.BaseURL, llmCfg.BaseURL, llmCfg.Model)

	lambdaworker.RunWorker(version, func(opts *lambdaworker.Options) error {
		opts.TaskQueue = queues.Lambda
		opts.ClientOptions = temporalCfg.ClientOptions()
		opts.WorkerOptions.DeploymentOptions.UseVersioning = true
		opts.WorkerOptions.DeploymentOptions.Version = version
		opts.WorkerOptions.DeploymentOptions.DefaultVersioningBehavior = workflow.VersioningBehaviorPinned

		opts.RegisterWorkflowWithOptions(proof.ProofWorkflow, workflow.RegisterOptions{
			Name: proof.WorkflowName,
		})
		opts.RegisterActivityWithOptions(storageAct.CheckStorage, activity.RegisterOptions{
			Name: proof.ActivityLambdaStorage,
		})
		opts.RegisterActivityWithOptions(bedrockAct.CheckBedrock, activity.RegisterOptions{
			Name: proof.ActivityBedrock,
		})
		opts.RegisterActivityWithOptions(internalAct.CheckInternalRoute, activity.RegisterOptions{
			Name: proof.ActivityInternalRoute,
		})
		opts.RegisterActivityWithOptions(llmAct.CheckLLMGateway, activity.RegisterOptions{
			Name: proof.ActivityLLMGateway,
		})
		return nil
	})
}
