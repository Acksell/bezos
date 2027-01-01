package table

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestKeyDefHelpers(t *testing.T) {
	require.Equal(t, KeyDef{Name: "pk", Kind: KeyKindS}, String("pk"))
	require.Equal(t, KeyDef{Name: "version", Kind: KeyKindN}, Number("version"))
	require.Equal(t, KeyDef{Name: "hash", Kind: KeyKindB}, Bytes("hash"))
}
