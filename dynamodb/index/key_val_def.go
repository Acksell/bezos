package index

import (
	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
)

// KeyValDef combines a key definition with a value definition.
//
// Examples:
//
//	// Using a format pattern:
//	index.KeyValDef{
//	    KeyDef: table.String("gsi1pk"),
//	    ValDef: val.Fmt("EMAIL#{email}"),
//	}
//
//	// Copying from an existing field:
//	index.KeyValDef{
//	    KeyDef: table.String("gsi1pk"),
//	    ValDef: val.FromField("email"),
//	}
//
//	// Using a constant value:
//	index.KeyValDef{
//	    KeyDef: table.String("gsi1pk"),
//	    ValDef: val.String("PROFILE"),
//	}
type KeyValDef struct {
	KeyDef table.KeyDef
	ValDef val.ValDef
}
