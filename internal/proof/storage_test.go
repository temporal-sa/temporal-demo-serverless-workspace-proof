package proof_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/proof"
)

type fakeS3 struct {
	mu           sync.Mutex
	objects      map[string]map[string][]byte
	putErr       error
	getErr       error
	overrideBody *string
}

func newFakeS3() *fakeS3 {
	return &fakeS3{
		objects: make(map[string]map[string][]byte),
	}
}

func (f *fakeS3) PutObject(_ context.Context, params *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	if f.putErr != nil {
		return nil, f.putErr
	}
	body, err := io.ReadAll(params.Body)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	bucket := aws.ToString(params.Bucket)
	key := aws.ToString(params.Key)
	if f.objects[bucket] == nil {
		f.objects[bucket] = make(map[string][]byte)
	}
	f.objects[bucket][key] = body
	return &s3.PutObjectOutput{}, nil
}

func (f *fakeS3) GetObject(_ context.Context, params *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.overrideBody != nil {
		return &s3.GetObjectOutput{
			Body: io.NopCloser(strings.NewReader(*f.overrideBody)),
		}, nil
	}
	bucket := aws.ToString(params.Bucket)
	key := aws.ToString(params.Key)
	data, ok := f.objects[bucket][key]
	if !ok {
		return nil, fmt.Errorf("NoSuchKey: %s/%s", bucket, key)
	}
	return &s3.GetObjectOutput{
		Body: io.NopCloser(bytes.NewReader(append([]byte(nil), data...))),
	}, nil
}

type fakeDynamoDB struct {
	mu     sync.Mutex
	items  map[string]map[string]map[string]types.AttributeValue
	putErr error
	getErr error
}

func newFakeDynamoDB() *fakeDynamoDB {
	return &fakeDynamoDB{
		items: make(map[string]map[string]map[string]types.AttributeValue),
	}
}

func (f *fakeDynamoDB) PutItem(_ context.Context, params *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	if f.putErr != nil {
		return nil, f.putErr
	}
	pkAttr, ok := params.Item["pk"].(*types.AttributeValueMemberS)
	if !ok || pkAttr.Value == "" {
		return nil, errors.New("ValidationException: missing string hash key pk")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	table := aws.ToString(params.TableName)
	if f.items[table] == nil {
		f.items[table] = make(map[string]map[string]types.AttributeValue)
	}
	copied := make(map[string]types.AttributeValue, len(params.Item))
	for k, v := range params.Item {
		copied[k] = v
	}
	f.items[table][pkAttr.Value] = copied
	return &dynamodb.PutItemOutput{}, nil
}

func (f *fakeDynamoDB) GetItem(_ context.Context, params *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	pkAttr, ok := params.Key["pk"].(*types.AttributeValueMemberS)
	if !ok || pkAttr.Value == "" {
		return nil, errors.New("ValidationException: missing string key pk")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	table := aws.ToString(params.TableName)
	item := f.items[table][pkAttr.Value]
	return &dynamodb.GetItemOutput{Item: item}, nil
}

func TestStorageCheck_WritesAndReadsS3AndDynamoDBMarkers(t *testing.T) {
	s3Fake := newFakeS3()
	ddbFake := newFakeDynamoDB()

	act := proof.NewStorageActivities(s3Fake, ddbFake, "fieldkit-test-bucket", "fieldkit-test-table", proof.WorkerK8s)
	res, err := act.CheckStorage(context.Background(), proof.StorageCheckInput{RunID: "run-42"})
	if err != nil {
		t.Fatalf("CheckStorage() error = %v", err)
	}

	if !res.Passed {
		t.Fatalf("Passed = false, want true")
	}
	if res.Worker != proof.WorkerK8s {
		t.Fatalf("Worker = %q, want %q", res.Worker, proof.WorkerK8s)
	}
	if res.Markers == nil || res.Markers.S3 == nil || res.Markers.DynamoDB == nil {
		t.Fatalf("expected both S3 and DynamoDB markers, got %+v", res.Markers)
	}
	if res.Markers.S3.Bucket != "fieldkit-test-bucket" {
		t.Fatalf("S3.Bucket = %q", res.Markers.S3.Bucket)
	}
	if res.Markers.S3.Key != "proof/run-42/k8s-worker.txt" {
		t.Fatalf("S3.Key = %q, want proof/run-42/k8s-worker.txt", res.Markers.S3.Key)
	}
	if res.Markers.S3.Value != "proof-marker:run-42:k8s-worker" {
		t.Fatalf("S3.Value = %q, want proof-marker:run-42:k8s-worker", res.Markers.S3.Value)
	}
	if res.Markers.DynamoDB.Table != "fieldkit-test-table" {
		t.Fatalf("DynamoDB.Table = %q", res.Markers.DynamoDB.Table)
	}
	if res.Markers.DynamoDB.PK != "proof#run-42#k8s-worker" {
		t.Fatalf("DynamoDB.PK = %q, want proof#run-42#k8s-worker", res.Markers.DynamoDB.PK)
	}
	if res.Markers.DynamoDB.Value != "proof-marker:run-42:k8s-worker" {
		t.Fatalf("DynamoDB.Value = %q, want proof-marker:run-42:k8s-worker", res.Markers.DynamoDB.Value)
	}
}

func TestStorageCheck_RejectsMissingEnvConfig(t *testing.T) {
	act := proof.NewStorageActivities(newFakeS3(), newFakeDynamoDB(), "", "table", proof.WorkerLambda)
	_, err := act.CheckStorage(context.Background(), proof.StorageCheckInput{RunID: "run-1"})
	if err == nil || !strings.Contains(err.Error(), "PROOF_S3_BUCKET") {
		t.Fatalf("expected PROOF_S3_BUCKET error, got %v", err)
	}
	assertNonRetryable(t, err)

	actNoTable := proof.NewStorageActivities(newFakeS3(), newFakeDynamoDB(), "bucket", "", proof.WorkerLambda)
	_, err = actNoTable.CheckStorage(context.Background(), proof.StorageCheckInput{RunID: "run-1"})
	if err == nil || !strings.Contains(err.Error(), "PROOF_DYNAMODB_TABLE") {
		t.Fatalf("expected PROOF_DYNAMODB_TABLE error, got %v", err)
	}
	assertNonRetryable(t, err)
}

func TestStorageCheck_ReportsS3AndDynamoDBFailures(t *testing.T) {
	t.Run("s3 put failure", func(t *testing.T) {
		s3Fake := newFakeS3()
		s3Fake.putErr = errors.New("AccessDenied: vpc endpoint mismatch")
		act := proof.NewStorageActivities(s3Fake, newFakeDynamoDB(), "b", "t", proof.WorkerLambda)
		_, err := act.CheckStorage(context.Background(), proof.StorageCheckInput{RunID: "run-1"})
		if err == nil || !strings.Contains(err.Error(), "AccessDenied") {
			t.Fatalf("expected AccessDenied error, got %v", err)
		}
	})

	t.Run("s3 readback mismatch", func(t *testing.T) {
		s3Fake := newFakeS3()
		corrupt := "corrupted-marker"
		s3Fake.overrideBody = &corrupt
		act := proof.NewStorageActivities(s3Fake, newFakeDynamoDB(), "b", "t", proof.WorkerLambda)
		_, err := act.CheckStorage(context.Background(), proof.StorageCheckInput{RunID: "run-1"})
		if err == nil || !strings.Contains(err.Error(), "mismatch") {
			t.Fatalf("expected mismatch error, got %v", err)
		}
	})

	t.Run("dynamodb put failure", func(t *testing.T) {
		ddbFake := newFakeDynamoDB()
		ddbFake.putErr = errors.New("ResourceNotFoundException")
		act := proof.NewStorageActivities(newFakeS3(), ddbFake, "b", "t", proof.WorkerK8s)
		_, err := act.CheckStorage(context.Background(), proof.StorageCheckInput{RunID: "run-1"})
		if err == nil || !strings.Contains(err.Error(), "ResourceNotFoundException") {
			t.Fatalf("expected ResourceNotFoundException error, got %v", err)
		}
	})
}
