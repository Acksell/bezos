package ddbsdk

import (
	"reflect"
	"slices"
	"testing"
)

type shadowedBase struct {
	Name int `dynamodbav:"name"`
	Age  int
}

type shadowing struct {
	shadowedBase
	Name string `dynamodbav:"name"`
}

type tiedA struct{ X string }
type tiedB struct{ X int }

type tied struct {
	tiedA
	tiedB
	Y string
}

type taggedTie struct {
	tiedA
	Inner struct{ X string } `dynamodbav:"-"`
	tagged
}

type tagged struct {
	X bool `dynamodbav:"X"`
}

func TestAttributeFields_ShallowestFieldWins(t *testing.T) {
	names, types := attributeFields(reflect.TypeFor[shadowing](), "")
	if want := []string{"Age", "name"}; !slices.Equal(names, want) {
		t.Fatalf("names: got %v, want %v", names, want)
	}
	if types["name"] != reflect.TypeFor[string]() {
		t.Fatalf("name: got %v, want the outer string field", types["name"])
	}
}

func TestAttributeFields_TieAtOneDepthLeavesTheNameOut(t *testing.T) {
	names, _ := attributeFields(reflect.TypeFor[tied](), "")
	if want := []string{"Y"}; !slices.Equal(names, want) {
		t.Fatalf("got %v, want %v", names, want)
	}
}

func TestAttributeFields_TaggedFieldBreaksATie(t *testing.T) {
	names, types := attributeFields(reflect.TypeFor[taggedTie](), "")
	if want := []string{"X"}; !slices.Equal(names, want) {
		t.Fatalf("got %v, want %v", names, want)
	}
	if types["X"] != reflect.TypeFor[bool]() {
		t.Fatalf("X: got %v, want the tagged bool field", types["X"])
	}
}
