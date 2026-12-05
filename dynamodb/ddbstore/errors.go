package ddbstore

import (
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
)

// The store answers with the errors a caller would get from the AWS SDK, so
// that code branching on them behaves the same against the store. The types
// and error codes match; the message text is not guaranteed to.

// validationErrorf is DynamoDB's answer to a request it rejects. The AWS SDK
// has no named type for it: callers see a smithy.APIError whose code is
// ValidationException.
func validationErrorf(format string, args ...any) error {
	return &smithy.GenericAPIError{
		Code:    "ValidationException",
		Message: fmt.Sprintf(format, args...),
		Fault:   smithy.FaultClient,
	}
}

// asValidation turns the error of an expression package into a
// ValidationException. Errors that already are API errors pass through.
func asValidation(what string, err error) error {
	if err == nil {
		return nil
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return err
	}
	return validationErrorf("Invalid %s: %v", what, err)
}

func errTableNotFound() error {
	return &types.ResourceNotFoundException{Message: aws.String("Requested resource not found")}
}

func errConditionFailed(item map[string]types.AttributeValue) error {
	return &types.ConditionalCheckFailedException{
		Message: aws.String("The conditional request failed"),
		Item:    item,
	}
}

// errLegacyParameter rejects the parameters DynamoDB keeps for requests
// written before expressions existed. The store does not implement them,
// and ignoring one would quietly drop a condition or a filter.
func errLegacyParameter(used bool, name, instead string) error {
	if !used {
		return nil
	}
	return fmt.Errorf("ddbstore: the legacy parameter %s is not supported, use %s instead", name, instead)
}

// firstError returns the first error that is not nil.
func firstError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
