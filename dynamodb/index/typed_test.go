package index_test

import (
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
)

type revision struct {
	DocID   string `dynamodbav:"docID"`
	Version int    `dynamodbav:"version"`
}

func TestPrimaryBuildsThePrimaryIndex(t *testing.T) {
	byDigest := table.NewGSI("ByDigest", table.BinaryKey("gsi1pk"), table.NumberKey("gsi1sk"))
	revisions := table.New("revisions", table.StringKey("pk"), table.NumberKey("sk")).WithGSIs(byDigest)

	pi := index.Primary[revision](revisions,
		val.Fmt("DOC#{docID}"),
		val.FromField("version"),
	).WithGSIs(
		index.Secondary(byDigest, val.FromField("digest"), val.Number(1)),
	).WithDiscriminator("type", "revision").WithStructTagKey("json").WithAllowAmbiguousKeys()

	if pi.Table.Name != "revisions" || pi.Table.KeyDefinitions.SortKey != (table.KeyDef{Name: "sk", Kind: table.KeyKindN}) {
		t.Errorf("the table is %+v", pi.Table)
	}
	if pi.PartitionKey.Format == nil || pi.PartitionKey.Format.Raw != "DOC#{docID}" {
		t.Errorf("the partition key is %+v", pi.PartitionKey)
	}
	if pi.SortKey == nil || pi.SortKey.FromField != "version" {
		t.Errorf("the sort key is %+v", pi.SortKey)
	}
	if len(pi.Secondary) != 1 || pi.Secondary[0].GSI.Name != "ByDigest" ||
		pi.Secondary[0].Partition.FromField != "digest" || pi.Secondary[0].Sort == nil || pi.Secondary[0].Sort.Const == nil {
		t.Errorf("the secondary indexes are %+v", pi.Secondary)
	}
	if pi.Discriminator == nil || *pi.Discriminator != (index.Discriminator{Attribute: "type", Equals: "revision"}) {
		t.Errorf("the discriminator is %+v", pi.Discriminator)
	}
	if pi.TagKey != "json" || !pi.AllowAmbiguousKeys {
		t.Errorf("TagKey is %q and AllowAmbiguousKeys is %v", pi.TagKey, pi.AllowAmbiguousKeys)
	}
	if err := pi.Validate(); err != nil {
		t.Errorf("Validate: %v", err)
	}
}

func TestNoSortKeyLeavesTheSortKeyUnset(t *testing.T) {
	byAuthor := table.NewGSI("ByAuthor", table.StringKey("gsi1pk"), table.NoSortKey)
	feed := table.New("feed", table.StringKey("pk"), table.NoSortKey).WithGSIs(byAuthor)

	pi := index.Primary[revision](feed, val.Fmt("{docID}"), val.NoSortKey).
		WithGSIs(index.Secondary(byAuthor, val.Fmt("{docID}"), val.NoSortKey))
	if pi.SortKey != nil {
		t.Errorf("the sort key is %+v, want none", pi.SortKey)
	}
	if pi.Table.KeyDefinitions.SortKey != (table.KeyDef{}) {
		t.Errorf("the table has the sort key %+v, want none", pi.Table.KeyDefinitions.SortKey)
	}
	if pi.Secondary[0].Sort != nil {
		t.Errorf("the GSI sort key is %+v, want none", pi.Secondary[0].Sort)
	}
}

// With methods return a changed copy. An index that is built from another
// does not change it.
func TestWithMethodsLeaveTheirIndexAlone(t *testing.T) {
	g1 := table.NewGSI("G1", table.StringKey("g1pk"), table.StringKey("g1sk"))
	g2 := table.NewGSI("G2", table.StringKey("g2pk"), table.StringKey("g2sk"))
	base := table.New("t", table.StringKey("pk"), table.StringKey("sk"))
	one := base.WithGSIs(g1)
	two := one.WithGSIs(g2)
	if len(base.GSIs) != 0 || len(one.GSIs) != 1 || len(two.GSIs) != 2 {
		t.Errorf("the tables have %d, %d and %d GSIs, want 0, 1 and 2", len(base.GSIs), len(one.GSIs), len(two.GSIs))
	}

	plain := index.Primary[revision](two, val.Fmt("{docID}"), val.Fmt("X")).
		WithGSIs(index.Secondary(g1, val.Fmt("A"), val.Fmt("B")))
	both := plain.WithGSIs(index.Secondary(g2, val.Fmt("A"), val.Fmt("B"))).WithDiscriminator("type", "x")
	if len(plain.Secondary) != 1 || plain.Discriminator != nil || len(both.Secondary) != 2 {
		t.Errorf("the indexes have %d and %d secondary indexes, want 1 and 2", len(plain.Secondary), len(both.Secondary))
	}
}

// compileError type-checks a file that declares the given index, and
// returns the first error of the compiler, or "". imp imports the packages
// of this module from source. It is shared, so that they are read once.
func compileError(t *testing.T, fset *token.FileSet, imp types.Importer, declaration string) string {
	t.Helper()
	src := `package p

import (
	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
)

type Revision struct{}

var (
	ByDigest  = table.NewGSI("ByDigest", table.BinaryKey("gsi1pk"), table.NumberKey("gsi1sk"))
	Revisions = table.New("revisions", table.StringKey("pk"), table.NumberKey("sk")).WithGSIs(ByDigest)
	Feed      = table.New("feed", table.StringKey("pk"), table.NoSortKey)
)

var _ = ` + declaration + "\n"

	file, err := parser.ParseFile(fset, "p.go", src, 0)
	if err != nil {
		t.Fatalf("parsing %s: %v", declaration, err)
	}
	var first string
	conf := types.Config{
		Importer: imp,
		Error: func(err error) {
			if first == "" {
				first = err.Error()
			}
		},
	}
	conf.Check("p", fset, []*ast.File{file}, nil)
	return first
}

// The compiler checks that a key value has the type of its key attribute.
func TestKeyValuesOfTheWrongTypeDoNotCompile(t *testing.T) {
	if testing.Short() {
		t.Skip("type-checks the packages from source")
	}
	fset := token.NewFileSet()
	imp := importer.ForCompiler(fset, "source", nil)
	for _, tc := range []struct {
		name        string
		declaration string
		want        string
	}{
		{"keys of the right types",
			`index.Primary[Revision](Revisions, val.Fmt("DOC#{docID}"), val.Number(1))`, ""},
		{"keys copied from fields",
			`index.Primary[Revision](Revisions, val.FromField("docID"), val.FromField("version"))`, ""},
		{"a GSI with keys of the right types",
			`index.Secondary(ByDigest, val.Bytes("SGk="), val.FromField("size"))`, ""},
		{"no sort key on a table without one",
			`index.Primary[Revision](Feed, val.Fmt("{docID}"), val.NoSortKey)`, ""},

		{"a pattern as a number sort key",
			`index.Primary[Revision](Revisions, val.Fmt("DOC#{docID}"), val.Fmt("V#{version}"))`,
			"val.Value[table.String] does not satisfy val.For[table.Number]"},
		{"a number as a string partition key",
			`index.Primary[Revision](Revisions, val.Number(1), val.Number(1))`,
			"val.Value[table.Number] does not satisfy val.For[table.String]"},
		{"a string as a binary GSI partition key",
			`index.Secondary(ByDigest, val.String("X"), val.Number(1))`,
			"val.Value[table.String] does not satisfy val.For[table.Binary]"},
		{"no sort key on a table that has one",
			`index.Primary[Revision](Revisions, val.Fmt("DOC#{docID}"), val.NoSortKey)`,
			"val.Value[table.NoSort] does not satisfy val.For[table.Number]"},
		{"a sort key on a table that has none",
			`index.Primary[Revision](Feed, val.Fmt("{docID}"), val.Fmt("X"))`,
			"val.Value[table.String] does not satisfy val.For[table.NoSort]"},
	} {
		got := compileError(t, fset, imp, tc.declaration)
		switch {
		case tc.want == "" && got != "":
			t.Errorf("%s: does not compile: %s", tc.name, got)
		case tc.want != "" && !strings.Contains(got, tc.want):
			t.Errorf("%s:\n got: %s\nwant: %s", tc.name, got, tc.want)
		}
	}
}
