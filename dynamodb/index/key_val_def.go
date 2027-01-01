package index

import (
	"github.com/acksell/bezos/dynamodb/index/keyfmt"
	"github.com/acksell/bezos/dynamodb/table"
)

// KeyValDef combines a key definition with a value definition.
//
// Examples:
//
//	// Using a format pattern:
//	index.KeyValDef{
//	    KeyDef: table.String("gsi1pk"),
//	    ValDef: keyfmt.String("EMAIL#{email}"),
//	}
//
//	// Copying from an existing field:
//	index.KeyValDef{
//	    KeyDef: table.String("gsi1pk"),
//	    ValDef: keyfmt.FromField("email"),
//	}
//
//	// Using a constant value:
//	index.KeyValDef{
//	    KeyDef: table.String("gsi1pk"),
//	    ValDef: keyfmt.String("PROFILE"),
//	}
type KeyValDef struct {
	KeyDef table.KeyDef
	ValDef keyfmt.ValDef
}
