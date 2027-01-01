package example

import "time"

// User represents a user entity stored in DynamoDB.
type User struct {
	UserID    string    `dynamodbav:"id"`
	Email     string    `dynamodbav:"email"`
	Name      string    `dynamodbav:"name"`
	UpdatedAt time.Time `dynamodbav:"updatedAt"`
}

// IsValid implements ddbsdk.DynamoEntity.
func (u *User) IsValid() error {
	return nil
}

// VersionField implements ddbsdk.VersionedDynamoEntity.
func (u *User) VersionField() (string, any) {
	return "updatedAt", u.UpdatedAt
}

// Order represents an order entity stored in DynamoDB.
type Order struct {
	TenantID string `dynamodbav:"tenantID"`
	OrderID  string `dynamodbav:"orderID"`
	Amount   int    `dynamodbav:"amount"`
}

// IsValid implements ddbsdk.DynamoEntity.
func (o *Order) IsValid() error {
	return nil
}

// Delivery is a delivery of a tenant. Its sort key holds the region, the day
// and the ID of the delivery.
type Delivery struct {
	TenantID   string    `dynamodbav:"tenantID"`
	Region     string    `dynamodbav:"region"`
	Day        time.Time `dynamodbav:"day"`
	DeliveryID string    `dynamodbav:"id"`
	Parcels    int       `dynamodbav:"parcels"`
}

// IsValid implements ddbsdk.DynamoEntity.
func (d *Delivery) IsValid() error {
	return nil
}

// Message represents a chat message in a project's conversation history.
type Message struct {
	ChatID      string    `dynamodbav:"chatID"`
	SequenceNum int64     `dynamodbav:"sequenceNum"`
	Content     string    `dynamodbav:"content"`
	CreatedAt   time.Time `dynamodbav:"createdAt"`
}

// IsValid implements ddbsdk.DynamoEntity.
func (m *Message) IsValid() error {
	return nil
}

// Post is stored in the feed table next to comments. Its Type field holds
// the discriminator, which the generated puts set.
type Post struct {
	ID     string `dynamodbav:"id"`
	Type   string `dynamodbav:"type"`
	Author string `dynamodbav:"author"`
	Title  string `dynamodbav:"title"`
}

// IsValid implements ddbsdk.DynamoEntity.
func (p *Post) IsValid() error { return nil }

// Comment is stored in the feed table next to posts. Its Type field holds
// the discriminator, which the generated puts set.
type Comment struct {
	ID     string `dynamodbav:"id"`
	Type   string `dynamodbav:"type"`
	Author string `dynamodbav:"author"`
	Text   string `dynamodbav:"text"`
}

// IsValid implements ddbsdk.DynamoEntity.
func (c *Comment) IsValid() error { return nil }

// Bookmark uses json tags only. Its index sets TagKey: "json".
type Bookmark struct {
	UserID string `json:"userID"`
	URL    string `json:"url"`
	Title  string `json:"title,omitempty"`
}

// IsValid implements ddbsdk.DynamoEntity.
func (b *Bookmark) IsValid() error { return nil }

// ArchiveMeta is the metadata of an archived note.
type ArchiveMeta struct {
	Kind   string `dynamodbav:"kind"`
	Reason string `dynamodbav:"reason"`
}

// Archived keeps its discriminator in Meta.Kind; the generated puts
// allocate Meta when it is nil.
type Archived struct {
	Owner string       `dynamodbav:"owner"`
	ID    string       `dynamodbav:"id"`
	Meta  *ArchiveMeta `dynamodbav:"meta"`
}

// IsValid implements ddbsdk.DynamoEntity.
func (a *Archived) IsValid() error { return nil }

// Tagged keeps its discriminator in the map Labels, under "kind".
type Tagged struct {
	Owner  string            `dynamodbav:"owner"`
	ID     string            `dynamodbav:"id"`
	Labels map[string]string `dynamodbav:"labels"`
}

// IsValid implements ddbsdk.DynamoEntity.
func (t *Tagged) IsValid() error { return nil }

// Revision is one saved version of a document.
type Revision struct {
	DocID   string `dynamodbav:"docID"`
	Version int    `dynamodbav:"version"`
	// Digest is the hash of the content, and Size its length in bytes.
	Digest []byte `dynamodbav:"digest"`
	Size   int64  `dynamodbav:"size"`
}

func (r *Revision) IsValid() error { return nil }

// Membership is the membership of a user in a group.
type Membership struct {
	UserID  string `dynamodbav:"userID"`
	GroupID string `dynamodbav:"groupID"`
	Role    string `dynamodbav:"role"`
}

// IsValid implements ddbsdk.DynamoEntity.
func (m *Membership) IsValid() error {
	return nil
}
