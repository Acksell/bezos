package conformance

import (
	"context"
	"os"
	"testing"

	"github.com/acksell/bezos/dynamodb/ddbstore"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/require"
)

var (
	_ client = (*ddbstore.Store)(nil)
	_ client = (*dynamodb.Client)(nil)
)

func TestConformance(t *testing.T) {
	t.Run("store", func(t *testing.T) {
		store, err := ddbstore.New(ddbstore.StoreOptions{InMemory: true})
		require.NoError(t, err)
		t.Cleanup(func() { store.Close() })
		runAll(t, target{client: store, knownGaps: gapsByCase(storeKnownGaps)})
	})

	t.Run("aws", func(t *testing.T) {
		if os.Getenv("BEZOS_CONFORMANCE_AWS") == "" {
			t.Skip("set BEZOS_CONFORMANCE_AWS=1 to run the cases against real DynamoDB")
		}
		runAll(t, target{client: awsClient(t), eventual: true})
	})
}

// knownGap is a reason, and the cases a target fails for that reason.
type knownGap struct {
	reason string
	cases  []string
}

// gapsByCase indexes known gaps by "Group/case".
func gapsByCase(gaps []knownGap) map[string]string {
	byCase := map[string]string{}
	for _, gap := range gaps {
		for _, id := range gap.cases {
			byCase[id] = gap.reason
		}
	}
	return byCase
}

// storeKnownGaps lists the cases the store fails today, by reason. Fixing a
// gap means deleting its lines.
var storeKnownGaps = []knownGap{
	{"placeholders that no expression uses are not rejected", []string{
		"Condition/unused_name_placeholder",
		"Condition/unused_value_placeholder",
		"Errors/update_unused_value_placeholder",
	}},
}

// awsClient builds a DynamoDB client from the standard AWS environment
// variables. It reads static credentials only, which keeps the AWS config
// module, and the SSO and profile machinery behind it, out of this module.
func awsClient(t *testing.T) *dynamodb.Client {
	t.Helper()
	region := os.Getenv("AWS_REGION")
	if region == "" {
		region = os.Getenv("AWS_DEFAULT_REGION")
	}
	require.NotEmpty(t, region, "AWS_REGION is required")
	creds := aws.Credentials{
		AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		SessionToken:    os.Getenv("AWS_SESSION_TOKEN"),
		Source:          "environment",
	}
	require.NotEmpty(t, creds.AccessKeyID, "AWS_ACCESS_KEY_ID is required")
	require.NotEmpty(t, creds.SecretAccessKey, "AWS_SECRET_ACCESS_KEY is required")

	opts := dynamodb.Options{
		Region: region,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return creds, nil
		}),
	}
	if endpoint := os.Getenv("BEZOS_CONFORMANCE_ENDPOINT"); endpoint != "" {
		opts.BaseEndpoint = aws.String(endpoint)
	}
	return dynamodb.New(opts)
}
