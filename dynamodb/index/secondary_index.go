package index

import (
	"fmt"

	"github.com/acksell/bezos/dynamodb/index/keyfmt"
	"github.com/acksell/bezos/dynamodb/table"
)

// SecondaryIndex says how an entity builds its keys in a Global Secondary
// Index (GSI) of its table.
//
// Example:
//
//	index.SecondaryIndex{
//	    GSI:       UserTable.GSIs[0],
//	    Partition: keyfmt.String("EMAIL#{email}"),
//	    Sort:      keyfmt.String("USER#{id}").Ptr(),
//	}
//
// A GSI can use a key attribute of the table as one of its own keys. The
// PrimaryIndex already says how that attribute is built, in PartitionKey or
// SortKey, so the SecondaryIndex leaves its pattern out. A GSI with the
// table's sort key "sk" as its sort key sets only Partition:
//
//	index.SecondaryIndex{
//	    GSI:       OrderTable.GSIs[1], // partition key "status", sort key "sk"
//	    Partition: keyfmt.String("STATUS#{status}"),
//	}
//
// An inverted index has the table's sort key as its partition key and the
// table's partition key as its sort key. It sets neither:
//
//	index.SecondaryIndex{GSI: OrderTable.GSIs[2]} // partition key "sk", sort key "pk"
//
// [PrimaryIndex.Validate] fails when a pattern is given for such a key.
type SecondaryIndex struct {
	// GSI is the GSI definition from the table (contains Name and KeyDefinitions)
	GSI table.GSIDefinition
	// Partition defines how to derive the GSI partition key value. Leave
	// it out when the partition key of the GSI is a key attribute of the
	// table.
	Partition keyfmt.ValDef
	// Sort defines how to derive the GSI sort key value. Leave it out when
	// the GSI has no sort key, or when its sort key is a key attribute of
	// the table.
	Sort *keyfmt.ValDef
}

// Name returns the GSI name.
func (si SecondaryIndex) Name() string {
	return si.GSI.Name
}

// KeyDefinition returns the key definition for this GSI.
func (si SecondaryIndex) KeyDefinition() table.PrimaryKeyDefinition {
	return si.GSI.KeyDefinitions
}

// Validate checks that the SecondaryIndex names a GSI and its partition
// key. [PrimaryIndex.Validate] checks its patterns, which depend on the key
// attributes of the table.
func (si SecondaryIndex) Validate() error {
	if si.GSI.Name == "" {
		return fmt.Errorf("secondary index GSI name is required")
	}
	if si.GSI.KeyDefinitions.PartitionKey.Name == "" {
		return fmt.Errorf("partition key name is required for GSI %q", si.GSI.Name)
	}
	return nil
}
