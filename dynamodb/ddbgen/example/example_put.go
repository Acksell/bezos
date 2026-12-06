//go:build ignore

// This file demonstrates usage of the generated code.
// It's excluded from the build to avoid circular dependency during generation.

package example

import (
	"context"
	"fmt"

	"github.com/acksell/bezos/dynamodb/ddbiface"
	"github.com/acksell/bezos/dynamodb/ddbsdk"
)

func main() {
	// Create a new user entity
	user := &User{
		UserID: "123",
		Email:  "admin@example.com",
		Name:   "John Doe",
	}
	var aws ddbiface.ReadWriteClient
	db := ddbsdk.NewClient(aws) // won't work if ran, but illustrates usage of the generated code

	ctx := context.Background()

	// Put the user into DynamoDB
	putOp := UserIndex.UnsafePut(user)
	if err := db.PutItem(ctx, putOp); err != nil {
		panic(fmt.Sprintf("failed to put item: %v", err))
	}

	// Update the user's name
	updateOp := UserIndex.UnsafeUpdate(user.UserID)
	updateOp.AddOp(ddbsdk.SetFieldOp("name", "Jane Doe"))
	if err := db.UpdateItem(ctx, updateOp); err != nil {
		panic(fmt.Sprintf("failed to update item: %v", err))
	}

	// Delete the user
	deleteOp := UserIndex.Delete(user.UserID)
	if err := db.DeleteItem(ctx, deleteOp); err != nil {
		panic(fmt.Sprintf("failed to delete item: %v", err))
	}

	// tx
	tx := db.NewTx()
	tx.AddAction(
		UserIndex.UnsafePut(user),
		UserIndex.UnsafeUpdate(user.UserID).AddOp(ddbsdk.SetFieldOp("name", "Jane Doe")),
		UserIndex.Delete(user.UserID),
	)
	if err := tx.Commit(context.Background()); err != nil {
		panic(fmt.Sprintf("failed to commit transaction: %v", err))
	}

	// lookup - the generated Get knows the entity, so the result is a *User
	found, err := db.Get(ctx, UserIndex.Get(user.UserID))
	if err != nil {
		panic(fmt.Sprintf("failed to get item: %v", err))
	}
	if found != nil {
		fmt.Println(found.Name)
	}

	// query - using generated GSI builder, the items are users
	// A GSI can only be read eventually consistently, so only
	// EventuallyConsistent().NewQuery takes its queries.
	users, err := db.EventuallyConsistent().NewQuery(
		UserIndexGSI1.Partition("admin@example.com").IdEquals(user.UserID),
	).Descending().PageSize(20).QueryAll(ctx)
	if err != nil {
		panic(fmt.Sprintf("failed to query: %v", err))
	}
	for _, u := range users.Items {
		fmt.Println(u.Email)
	}

	// query - using primary index builder, the items are orders
	_ = db.NewQuery(
		OrderIndex.Partition("tenant-123").OrderIDBeginsWith("2024"),
	).Descending()

	batch := db.NewWriteBatch()
	batch.AddAction(
		UserIndex.UnsafePut(user),
		UserIndex.UnsafePut(user),
		UserIndex.Delete(user.UserID))

	_, _ = db.NewQuery(
		RandomEntityIndex.Partition(),
	).Descending().Next(ctx)
}
