package main

import (
	"context"
	"log"
	"os"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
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

	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background())
	if err != nil {
		log.Fatalf("load AWS config: %v", err)
	}

	s3Client := s3.NewFromConfig(awsCfg)
	ddbClient := dynamodb.NewFromConfig(awsCfg)
	storageAct := proof.NewStorageActivities(s3Client, ddbClient, storageCfg.S3Bucket, storageCfg.DynamoDBTable, proof.WorkerLambda)

	log.Printf("starting lambda-worker (deployment=%s build_id=%s task_queue=%s temporal=%s namespace=%s tls=%t)",
		version.DeploymentName, version.BuildID, queues.Lambda, temporalCfg.Address, temporalCfg.Namespace, temporalCfg.TLSEnabled)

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
		return nil
	})
}
