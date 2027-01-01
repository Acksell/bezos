package ddbgen

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/indices"
	"github.com/acksell/bezos/dynamodb/index/keyfmt"
	"github.com/acksell/bezos/dynamodb/table"
)

type keyKindSeq int

type keyKindName string

type keyKindOctet uint8

// Time is a number, unlike time.Time.
type Time int64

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
	Octets  []keyKindOctet `dynamodbav:"octets"`
	Unix    Time           `dynamodbav:"unix"`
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
		"at":     "", "count": "", "tags": "", "hash": "", "extra": "", "octets": "",
		"unix": table.KeyKindN,
	}
	for tag, f := range keyKindTestFields() {
		if f.Kind != want[tag] {
			t.Errorf("field %q of type %s: kind %q, want %q", tag, f.Type, f.Kind, want[tag])
		}
	}
}

// A key that is copied from a field with keyfmt.FromField has the type of the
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
		{"unix", table.KeyKindN, "e.Unix", "unix Time"},
		{"small", table.KeyKindN, "e.Small", "small uint8"},
		{"score", table.KeyKindN, "e.Score", "score float64"},
		{"digest", table.KeyKindB, "e.Digest", "digest []byte"},
		{"name", table.KeyKindS, "e.Name", "name string"},
		{"version", table.KeyKindS, "strconv.FormatInt(int64(e.Version), 10)", "version int"},
	} {
		def := table.KeyDef{Name: "sk", Kind: tc.kind}
		kd, err := buildKeyData(keyfmt.FromField(tc.field), def, keyKindTestFields(), true, "E")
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
		useS = ` Use keyfmt.String.`
		useN = ` Use keyfmt.Number for a constant number, or keyfmt.FromField for a number field.`
		useB = ` Use keyfmt.Bytes for constant bytes, or keyfmt.FromField for a []byte field.`
	)
	for _, tc := range []struct {
		name string
		key  keyfmt.ValDef
		kind table.KeyKind
		want string
	}{
		{"a pattern with a field, in a number", keyfmt.String("V#{version}"), table.KeyKindN,
			`keyfmt.String("V#{version}") gives a string (S), but the key attribute "sk" is a number (N).` + useN},
		{"a pattern of one field, in a number", keyfmt.String("{version}"), table.KeyKindN,
			`keyfmt.String("{version}") gives a string (S), but the key attribute "sk" is a number (N).` + useN},
		{"a pattern without fields, in binary data", keyfmt.String("PROFILE"), table.KeyKindB,
			`keyfmt.String("PROFILE") gives a string (S), but the key attribute "sk" is binary data (B).` + useB},
		{"a string field, in a number", keyfmt.FromField("name"), table.KeyKindN,
			`keyfmt.FromField("name") gives a string (S), but the key attribute "sk" is a number (N).` + useN},
		{"a number field, in binary data", keyfmt.FromField("version"), table.KeyKindB,
			`keyfmt.FromField("version") gives a number (N), but the key attribute "sk" is binary data (B).` + useB},
		{"a []byte field, in a number", keyfmt.FromField("digest"), table.KeyKindN,
			`keyfmt.FromField("digest") gives binary data (B), but the key attribute "sk" is a number (N).` + useN},
		{"a time field, in a number", keyfmt.FromField("at"), table.KeyKindN,
			`keyfmt.FromField("at") gives a value of the Go type time.Time, but the key attribute "sk" is a number (N).` + useN},
		{"a pointer field, in a number", keyfmt.FromField("count"), table.KeyKindN,
			`keyfmt.FromField("count") gives a value of the Go type *int, but the key attribute "sk" is a number (N).` + useN},
		{"a string constant, in a number", keyfmt.ValDef{Const: {Kind: keyfmt.SpecKindS, Value: "X"}}, table.KeyKindN,
			`keyfmt.String("X") gives a string (S), but the key attribute "sk" is a number (N).` + useN},
		{"a number constant, in a string", keyfmt.Number(100), table.KeyKindS,
			`keyfmt.Number(100) gives a number (N), but the key attribute "sk" is a string (S).` + useS},
		{"a bytes constant, in a string", keyfmt.Bytes("SGVsbG8="), table.KeyKindS,
			`keyfmt.Bytes("SGVsbG8=") gives binary data (B), but the key attribute "sk" is a string (S).` + useS},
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

// A field tagged ",string" is stored as a string. It can be the source of a
// number key, but not the number key attribute itself.
func TestNumberKeyFromAFieldStoredAsAString(t *testing.T) {
	type entity struct {
		ID      string `dynamodbav:"id"`
		Version int    `dynamodbav:"version,string"`
	}
	infoWithSortKey := func(name string) indexInfo {
		tbl := table.TableDefinition{Name: "t", KeyDefinitions: {PartitionKey: table.String("pk"), SortKey: table.Number(name)}}
		info, err := entryToindexInfo(indices.Entry{EntityType: reflect.TypeFor[entity](), Index: &index.PrimaryIndex[entity]{
			Table: tbl, PartitionKey: keyfmt.String("{id}"), SortKey: keyfmt.FromField("version").Ptr(),
		}})
		if err != nil {
			t.Fatal(err)
		}
		return info
	}
	if _, err := generateCode("example", []indexInfo{infoWithSortKey("sk")}); err != nil {
		t.Errorf("a key attribute of another name: %v", err)
	}
	want := `the field Version is tagged ",string", so it is stored as a string (S), but it is the key attribute "version", which is a number (N). Remove ",string" from the tag.`
	if _, err := generateCode("example", []indexInfo{infoWithSortKey("version")}); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("the key attribute itself: got %v, want %s", err, want)
	}
}

func TestConstantsOfTheKindOfTheKeyAttribute(t *testing.T) {
	for _, tc := range []struct {
		key  keyfmt.ValDef
		kind table.KeyKind
		want string
	}{
		{keyfmt.ValDef{Const: {Kind: keyfmt.SpecKindS, Value: "X"}}, table.KeyKindS, `"X"`},
		{keyfmt.String("PROFILE"), table.KeyKindS, `"PROFILE"`},
		{keyfmt.Number(100), table.KeyKindN, `100`},
		{keyfmt.Bytes("SGk="), table.KeyKindB, `[]byte{0x48, 0x69}`},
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
	idx := rangeTestIndex("Revision", keyfmt.FromField("version"))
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
