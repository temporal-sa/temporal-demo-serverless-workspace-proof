package proof

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// S3API is the minimal subset of AWS SDK v2 *s3.Client used for proof checks.
type S3API interface {
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

// DynamoDBAPI is the minimal subset of AWS SDK v2 *dynamodb.Client used for proof checks.
type DynamoDBAPI interface {
	PutItem(ctx context.Context, params *dynamodb.PutItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
}

// StorageActivities implements S3 and DynamoDB write/read proof checks for a worker.
type StorageActivities struct {
	s3Client   S3API
	ddbClient  DynamoDBAPI
	bucket     string
	table      string
	workerName string
}

// NewStorageActivities constructs StorageActivities bound to a specific worker identity
// and platform-injected S3 bucket and DynamoDB table names.
func NewStorageActivities(s3Client S3API, ddbClient DynamoDBAPI, bucket, table, workerName string) *StorageActivities {
	return &StorageActivities{
		s3Client:   s3Client,
		ddbClient:  ddbClient,
		bucket:     strings.TrimSpace(bucket),
		table:      strings.TrimSpace(table),
		workerName: workerName,
	}
}

// CheckStorage writes and reads back a deterministic marker in both S3 and DynamoDB.
func (a *StorageActivities) CheckStorage(ctx context.Context, input StorageCheckInput) (StepResult, error) {
	if a.bucket == "" {
		return StepResult{}, nonRetryableConfigError("PROOF_S3_BUCKET is not set")
	}
	if a.table == "" {
		return StepResult{}, nonRetryableConfigError("PROOF_DYNAMODB_TABLE is not set")
	}
	if a.s3Client == nil {
		return StepResult{}, nonRetryableConfigError("S3 client is not configured")
	}
	if a.ddbClient == nil {
		return StepResult{}, nonRetryableConfigError("DynamoDB client is not configured")
	}

	runID := strings.TrimSpace(input.RunID)
	if runID == "" {
		runID = "unnamed"
	}

	markerValue := fmt.Sprintf("proof-marker:%s:%s", runID, a.workerName)
	s3Key := fmt.Sprintf("proof/%s/%s.txt", runID, a.workerName)
	ddbPK := fmt.Sprintf("proof#%s#%s", runID, a.workerName)

	// 1. S3 write and readback verification.
	_, err := a.s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(a.bucket),
		Key:         aws.String(s3Key),
		Body:        strings.NewReader(markerValue),
		ContentType: aws.String("text/plain; charset=utf-8"),
	})
	if err != nil {
		return StepResult{}, fmt.Errorf("s3 put %s/%s: %w", a.bucket, s3Key, err)
	}

	getOut, err := a.s3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(a.bucket),
		Key:    aws.String(s3Key),
	})
	if err != nil {
		return StepResult{}, fmt.Errorf("s3 get %s/%s: %w", a.bucket, s3Key, err)
	}
	defer getOut.Body.Close()

	bodyBytes, err := io.ReadAll(getOut.Body)
	if err != nil {
		return StepResult{}, fmt.Errorf("s3 read %s/%s: %w", a.bucket, s3Key, err)
	}
	if string(bodyBytes) != markerValue {
		return StepResult{}, fmt.Errorf("s3 readback mismatch for %s/%s: got %q, want %q", a.bucket, s3Key, string(bodyBytes), markerValue)
	}

	// 2. DynamoDB write and strongly consistent readback verification.
	_, err = a.ddbClient.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(a.table),
		Item: map[string]types.AttributeValue{
			"pk":        &types.AttributeValueMemberS{Value: ddbPK},
			"runId":     &types.AttributeValueMemberS{Value: runID},
			"worker":    &types.AttributeValueMemberS{Value: a.workerName},
			"marker":    &types.AttributeValueMemberS{Value: markerValue},
			"writtenAt": &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
		},
	})
	if err != nil {
		return StepResult{}, fmt.Errorf("dynamodb put %s/%s: %w", a.table, ddbPK, err)
	}

	itemOut, err := a.ddbClient.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(a.table),
		ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: ddbPK},
		},
	})
	if err != nil {
		return StepResult{}, fmt.Errorf("dynamodb get %s/%s: %w", a.table, ddbPK, err)
	}
	if len(itemOut.Item) == 0 {
		return StepResult{}, fmt.Errorf("dynamodb readback missing item %s/%s", a.table, ddbPK)
	}
	gotMarkerAttr, ok := itemOut.Item["marker"].(*types.AttributeValueMemberS)
	if !ok || gotMarkerAttr.Value != markerValue {
		return StepResult{}, fmt.Errorf("dynamodb readback mismatch for %s/%s: got %v, want %q", a.table, ddbPK, itemOut.Item["marker"], markerValue)
	}

	return StepResult{
		Worker: a.workerName,
		Passed: true,
		Detail: fmt.Sprintf("S3 (%s) and DynamoDB (%s) write/read verified", a.bucket, a.table),
		Markers: &StorageMarkers{
			S3: &S3Marker{
				Bucket: a.bucket,
				Key:    s3Key,
				Value:  markerValue,
			},
			DynamoDB: &DynamoDBMarker{
				Table: a.table,
				PK:    ddbPK,
				Value: markerValue,
			},
		},
	}, nil
}
