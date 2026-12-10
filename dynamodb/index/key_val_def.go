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
//	    KeyDef: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
//	    ValDef: val.Fmt("EMAIL#{email}").ValDef,
//	}
//
//	// Copying from an existing field:
//	index.KeyValDef{
//	    KeyDef: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
//	    ValDef: val.FromField("email").ValDef,
//	}
//
//	// Using a constant value:
//	index.KeyValDef{
//	    KeyDef: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
//	    ValDef: val.String("PROFILE").ValDef,
//	}
type KeyValDef struct {
	KeyDef table.KeyDef
	ValDef val.ValDef
}
