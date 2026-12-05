// Package conformance holds the behaviour cases that define what "works like
// DynamoDB" means for the store.
//
// Every case talks to DynamoDB through the same client interface, so the same
// case runs against the store and against the real service:
//
//	go test ./dynamodb/ddbstore/conformance/
//
// runs the cases against an in-memory store. To check that the expectations
// themselves are right, run them against real DynamoDB:
//
//	BEZOS_CONFORMANCE_AWS=1 AWS_REGION=eu-north-1 \
//	  AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... [AWS_SESSION_TOKEN=...] \
//	  go test ./dynamodb/ddbstore/conformance/ -run TestConformance/aws
//
// That run creates a few on-demand tables named bezos-conformance-<run id>-*,
// and deletes them when it finishes. If a run is killed, delete the leftover
// tables by that prefix. Set BEZOS_CONFORMANCE_ENDPOINT to point the same run
// at another DynamoDB-compatible endpoint.
//
// A case the store is known to fail is listed in storeKnownGaps with the
// reason, and is skipped for the store. Set BEZOS_CONFORMANCE_KNOWN_GAPS=run
// to run those cases anyway, for example to see which ones a change fixed.
package conformance
