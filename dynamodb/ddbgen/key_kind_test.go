package ddbgen

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
)

type keyKindSeq int

type keyKindName string

type keyKindFields struct {
	Name    string         `dynamodbav:"name"`
	Alias   keyKindName    `dynamodbav:"alias"`
	Version int            `dynamodbav:"version"`
	Seq     keyKindSeq     `dynamodbav:"seq"`
	Small   uint8          `dynamodbav:"small"`
	Score   float64        `dynamodbav:"score"`
	Digest  []byte         `dynamodbav:"digest"`
	At      time.Time      `dynamodbav:"at"`
	Count   *int           `dynamodbav:"count"`
	Tags    []string       `dynamodbav:"tags"`
	Hash    [4]byte        `dynamodbav:"hash"`
	Extra   map[string]int `dynamodbav:"extra"`
}

// keyKindTestFields are the fields of keyKindFields as the generator reads
// them from an entity.
func keyKindTestFields() map[string]fieldInfo {
	fields := map[string]fieldInfo{}
	typ := reflect.TypeFor[keyKindFields]()
	for i := range typ.NumField() {
		f := typ.Field(i)
		tag := f.Tag.Get("dynamodbav")
		fields[tag] = fieldInfo{Name: f.Name, Tag: tag, Type: reflectTypeString(f.Type), Kind: keyKindOf(f.Type)}
	}
	return fields
}

func TestKeyKindOfAField(t *testing.T) {
	want := map[string]table.KeyKind{
		"name": table.KeyKindS, "alias": table.KeyKindS,
		"version": table.KeyKindN, "seq": table.KeyKindN, "small": table.KeyKindN, "score": table.KeyKindN,
		"digest": table.KeyKindB,
		"at":     "", "count": "", "tags": "", "hash": "", "extra": "",
	}
	for tag, f := range keyKindTestFields() {
		if f.Kind != want[tag] {
			t.Errorf("field %q of type %s: kind %q, want %q", tag, f.Type, f.Kind, want[tag])
		}
	}
}

// A key that is copied from a field with val.FromField has the type of the
// key attribute in the table definition. A number or binary key attribute
// holds the value of the field as it is. A string key attribute holds its
// text.
func TestFromFieldFollowsTheKindOfTheKeyAttribute(t *testing.T) {
	for _, tc := range []struct {
		field      string
		kind       table.KeyKind
		fromEntity string
		param      string
	}{
		{"version", table.KeyKindN, "e.Version", "version int"},
		{"seq", table.KeyKindN, "e.Seq", "seq keyKindSeq"},
		{"small", table.KeyKindN, "e.Small", "small uint8"},
		{"score", table.KeyKindN, "e.Score", "score float64"},
		{"digest", table.KeyKindB, "e.Digest", "digest []byte"},
		{"name", table.KeyKindS, "e.Name", "name string"},
		{"version", table.KeyKindS, "strconv.FormatInt(int64(e.Version), 10)", "version int"},
	} {
		def := table.KeyDef{Name: "sk", Kind: tc.kind}
		kd, err := buildKeyData(val.FromField(tc.field).ValDef, def, keyKindTestFields(), true, "E")
		if err != nil {
			t.Errorf("%s in a key attribute of kind %s: %v", tc.field, tc.kind, err)
			continue
		}
		if kd.EntityFormatExpr != tc.fromEntity {
			t.Errorf("%s in a key attribute of kind %s: the key is %s, want %s", tc.field, tc.kind, kd.EntityFormatExpr, tc.fromEntity)
		}
		if got := kd.Params[0].Name + " " + kd.Params[0].Type; got != tc.param {
			t.Errorf("%s in a key attribute of kind %s: the param is %q, want %q", tc.field, tc.kind, got, tc.param)
		}
	}
}

func TestKeyOfAnotherKindThanTheKeyAttribute(t *testing.T) {
	const (
		useS = ` Use val.Fmt or val.String.`
		useN = ` Use val.Number for a constant number, or val.FromField for a number field.`
		useB = ` Use val.Bytes for constant bytes, or val.FromField for a []byte field.`
	)
	for _, tc := range []struct {
		name string
		key  val.ValDef
		kind table.KeyKind
		want string
	}{
		{"a pattern with a field, in a number", val.Fmt("V#{version}").ValDef, table.KeyKindN,
			`val.Fmt("V#{version}") gives a string (S), but the key attribute "sk" is a number (N).` + useN},
		{"a pattern of one field, in a number", val.Fmt("{version}").ValDef, table.KeyKindN,
			`val.Fmt("{version}") gives a string (S), but the key attribute "sk" is a number (N).` + useN},
		{"a pattern without fields, in binary data", val.Fmt("PROFILE").ValDef, table.KeyKindB,
			`val.Fmt("PROFILE") gives a string (S), but the key attribute "sk" is binary data (B).` + useB},
		{"a string field, in a number", val.FromField("name").ValDef, table.KeyKindN,
			`val.FromField("name") gives a string (S), but the key attribute "sk" is a number (N).` + useN},
		{"a number field, in binary data", val.FromField("version").ValDef, table.KeyKindB,
			`val.FromField("version") gives a number (N), but the key attribute "sk" is binary data (B).` + useB},
		{"a []byte field, in a number", val.FromField("digest").ValDef, table.KeyKindN,
			`val.FromField("digest") gives binary data (B), but the key attribute "sk" is a number (N).` + useN},
		{"a time field, in a number", val.FromField("at").ValDef, table.KeyKindN,
			`val.FromField("at") gives a value of the Go type time.Time, but the key attribute "sk" is a number (N).` + useN},
		{"a pointer field, in a number", val.FromField("count").ValDef, table.KeyKindN,
			`val.FromField("count") gives a value of the Go type *int, but the key attribute "sk" is a number (N).` + useN},
		{"a string constant, in a number", val.String("X").ValDef, table.KeyKindN,
			`val.String("X") gives a string (S), but the key attribute "sk" is a number (N).` + useN},
		{"a number constant, in a string", val.Number(100).ValDef, table.KeyKindS,
			`val.Number(100) gives a number (N), but the key attribute "sk" is a string (S).` + useS},
		{"a bytes constant, in a string", val.Bytes("SGVsbG8=").ValDef, table.KeyKindS,
			`val.Bytes("SGVsbG8=") gives binary data (B), but the key attribute "sk" is a string (S).` + useS},
	} {
		_, err := buildKeyData(tc.key, table.KeyDef{Name: "sk", Kind: tc.kind}, keyKindTestFields(), true, "E")
		if err == nil {
			t.Errorf("%s: no error", tc.name)
			continue
		}
		if err.Error() != tc.want {
			t.Errorf("%s:\n got: %s\nwant: %s", tc.name, err, tc.want)
		}
	}
}

func TestConstantsOfTheKindOfTheKeyAttribute(t *testing.T) {
	for _, tc := range []struct {
		key  val.ValDef
		kind table.KeyKind
		want string
	}{
		{val.String("X").ValDef, table.KeyKindS, `"X"`},
		{val.Fmt("PROFILE").ValDef, table.KeyKindS, `"PROFILE"`},
		{val.Number(100).ValDef, table.KeyKindN, `100`},
		{val.Bytes("SGk=").ValDef, table.KeyKindB, `[]byte{0x48, 0x69}`},
	} {
		kd, err := buildKeyData(tc.key, table.KeyDef{Name: "sk", Kind: tc.kind}, nil, true, "E")
		if err != nil {
			t.Errorf("%s: %v", tc.want, err)
			continue
		}
		if kd.FormatExpr != tc.want {
			t.Errorf("the key is %s, want %s", kd.FormatExpr, tc.want)
		}
	}
}

// DynamoDB has no begins_with for a number, so a number sort key gets no
// BeginsWith method. Its other methods send the number as it is.
func TestQueryMethodsOfANumberSortKey(t *testing.T) {
	idx := rangeTestIndex("Revision", val.FromField("version").ValDef)
	idx.Table.KeyDefinitions.SortKey.Kind = table.KeyKindN
	idx.Fields = append(idx.Fields, fieldInfo{Name: "Version", Tag: "version", Type: "int", Kind: table.KeyKindN})
	code, err := generateCode("example", []indexInfo{idx})
	if err != nil {
		t.Fatalf("generateCode: %v", err)
	}
	src := string(code)

	if strings.Contains(src, "BeginsWith(") {
		t.Errorf("the generated code has a BeginsWith on the number sort key")
	}
	for _, want := range []string{
		"func (q RevisionPrimaryQuery) VersionEquals(version int)",
		"ddbsdk.Equals(version)",
		"ddbsdk.Between(versionStart, versionEnd)",
		"ddbsdk.GreaterThan(version)",
		"ddbsdk.GreaterThanOrEqual(version)",
		"ddbsdk.LessThan(version)",
		"ddbsdk.LessThanOrEqual(version)",
		"SortKey:      version,",
		"SortKey:      e.Version,",
	} {
		if !strings.Contains(src, want) {
			t.Errorf("the generated code lacks %s", want)
		}
	}
	if strings.Contains(src, `"strconv"`) {
		t.Errorf("the generated code imports strconv, which no key uses")
	}
}
