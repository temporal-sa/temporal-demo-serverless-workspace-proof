package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	temporalCfg := config.TemporalFromEnv(os.Getenv)
	queues := config.TaskQueuesFromEnv(os.Getenv)
	storageCfg := config.StorageFromEnv(os.Getenv)

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		log.Fatalf("load AWS config: %v", err)
	}

	s3Client := s3.NewFromConfig(awsCfg)
	ddbClient := dynamodb.NewFromConfig(awsCfg)
	storageAct := proof.NewStorageActivities(s3Client, ddbClient, storageCfg.S3Bucket, storageCfg.DynamoDBTable, proof.WorkerK8s)

	temporalClient, err := dialWithRetry(ctx, temporalCfg.ClientOptions())
	if err != nil {
		log.Fatalf("dial Temporal: %v", err)
	}
	defer temporalClient.Close()

	w := worker.New(temporalClient, queues.K8s, worker.Options{})
	w.RegisterActivityWithOptions(storageAct.CheckStorage, activity.RegisterOptions{
		Name: proof.ActivityK8sStorage,
	})

	log.Printf("k8s-worker polling task queue %q (temporal=%s namespace=%s)",
		queues.K8s, temporalCfg.Address, temporalCfg.Namespace)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("k8s-worker exited with error: %v", err)
	}
}

func dialWithRetry(ctx context.Context, opts client.Options) (client.Client, error) {
	backoff := 1 * time.Second
	const maxBackoff = 15 * time.Second

	for {
		c, err := client.Dial(opts)
		if err == nil {
			return c, nil
		}
		log.Printf("Temporal dial failed (%v); retrying in %s", err, backoff)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}
