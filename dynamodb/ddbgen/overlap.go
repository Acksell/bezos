package ddbgen

import (
	"encoding/base64"
	"fmt"
	"strings"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/val"
)

// A keyspace is one set of keys in which items of different entities can
// meet: the primary key of a table, or the key of one of its GSIs.
type keyspace struct {
	Table string
	GSI   string // empty for the primary key
}

func (k keyspace) String() string {
	if k.GSI == "" {
		return fmt.Sprintf("table %q", k.Table)
	}
	return fmt.Sprintf("GSI %q of table %q", k.GSI, k.Table)
}

// keyUser is one entity's use of a keyspace.
type keyUser struct {
	Entity        string
	Partition     val.ValDef
	Sort          *val.ValDef
	Discriminator *index.Discriminator
	AllowOverlap  bool
}

// checkKeyOverlaps finds the entities whose keys can coincide in a table or
// GSI and that nothing tells apart. Such an entity needs a discriminator, or
// AllowAmbiguousKeys to acknowledge the overlap.
func checkKeyOverlaps(infos []indexInfo) error {
	spaces := map[keyspace][]keyUser{}
	var order []keyspace
	add := func(k keyspace, u keyUser) {
		if _, ok := spaces[k]; !ok {
			order = append(order, k)
		}
		spaces[k] = append(spaces[k], u)
	}
	for _, info := range infos {
		add(keyspace{Table: info.TableName}, keyUser{
			Entity:        info.EntityType,
			Partition:     info.PartitionKey,
			Sort:          info.SortKey,
			Discriminator: info.Discriminator,
			AllowOverlap:  info.AllowAmbiguousKeys,
		})
		for _, gsi := range info.GSIs {
			add(keyspace{Table: info.TableName, GSI: gsi.Name}, keyUser{
				Entity:        info.EntityType,
				Partition:     gsi.PKPattern,
				Sort:          gsi.SKPattern,
				Discriminator: info.Discriminator,
				AllowOverlap:  info.AllowAmbiguousKeys,
			})
		}
	}

	var problems []string
	for _, k := range order {
		users := spaces[k]
		for i := 0; i < len(users); i++ {
			for j := i + 1; j < len(users); j++ {
				a, b := users[i], users[j]
				if !keysCanCoincide(a, b) {
					continue
				}
				if a.Discriminator != nil && b.Discriminator != nil && a.Discriminator.Same(*b.Discriminator) {
					problems = append(problems, fmt.Sprintf(
						"%s: %s and %s have keys that can coincide (%s and %s), and both use the discriminator %s = %v; give them different values",
						k, a.Entity, b.Entity, describeKey(a), describeKey(b), a.Discriminator.Attribute, a.Discriminator.Equals))
					continue
				}
				var unsafe []string
				for _, pair := range [][2]keyUser{{a, b}, {b, a}} {
					x, other := pair[0], pair[1]
					if !x.AllowOverlap && !distinguished(x, other) {
						unsafe = append(unsafe, x.Entity)
					}
				}
				if len(unsafe) == 0 {
					continue
				}
				problems = append(problems, fmt.Sprintf(
					"%s: %s and %s have keys that can coincide (%s and %s); nothing tells them apart, so %s %s a discriminator",
					k, a.Entity, b.Entity, describeKey(a), describeKey(b), strings.Join(unsafe, " and "), map[bool]string{true: "needs", false: "need"}[len(unsafe) == 1]))
			}
		}
	}
	if len(problems) == 0 {
		return nil
	}
	return fmt.Errorf("entities whose keys can coincide:\n  %s\n\n"+
		"A discriminator is an attribute the items of an entity hold, with a value of their own.\n"+
		"Declare it on the index of each entity that needs one, for example\n"+
		"  Discriminator: &index.Discriminator{Attribute: \"type\", Equals: \"order\"},\n"+
		"or set AllowAmbiguousKeys: true on that index to accept that its typed reads\n"+
		"may decode the items of the other entity",
		strings.Join(problems, "\n  "))
}

// distinguished reports whether the typed reads of x can tell its items
// apart from those of other: x has a discriminator that other's items do
// not hold. Two discriminators on different attributes do not count, since
// nothing stops other's items from holding x's attribute.
func distinguished(x, other keyUser) bool {
	if x.Discriminator == nil {
		return false
	}
	if other.Discriminator == nil {
		return true
	}
	return other.Discriminator.Attribute == x.Discriminator.Attribute && !x.Discriminator.Same(*other.Discriminator)
}

func describeKey(u keyUser) string {
	s := patternText(&u.Partition)
	if u.Sort != nil {
		s += " / " + patternText(u.Sort)
	}
	return s
}

func patternText(vd *val.ValDef) string {
	switch {
	case vd == nil:
		return "*"
	case vd.Const != nil:
		return fmt.Sprintf("%v", constText(vd.Const))
	case vd.FromField != "":
		return "{" + vd.FromField + "}"
	case vd.Format != nil:
		return vd.Format.Raw
	}
	return "?"
}

// keysCanCoincide reports whether a key of a and a key of b can be equal:
// both their partition keys and their sort keys can.
func keysCanCoincide(a, b keyUser) bool {
	if !patternsIntersect(tokensOf(&a.Partition), tokensOf(&b.Partition)) {
		return false
	}
	return patternsIntersect(tokensOf(a.Sort), tokensOf(b.Sort))
}

// A token is one character of literal text, or a wildcard (a field
// reference), which can stand for any text.
type token struct {
	wildcard bool
	char     rune
}

func tokensOf(vd *val.ValDef) []token {
	if vd == nil || vd.IsZero() {
		// No pattern: the key can hold anything.
		return []token{{wildcard: true}}
	}
	if vd.Const != nil {
		return literalTokens(constText(vd.Const))
	}
	if vd.FromField != "" {
		return []token{{wildcard: true}}
	}
	var toks []token
	for _, part := range vd.Format.Parts {
		if part.IsLiteral {
			toks = append(toks, literalTokens(part.Value)...)
			continue
		}
		toks = append(toks, token{wildcard: true})
	}
	return toks
}

func literalTokens(s string) []token {
	toks := make([]token, 0, len(s))
	for _, r := range s {
		toks = append(toks, token{char: r})
	}
	return toks
}

func constText(c *val.ConstValue) string {
	if b, ok := c.Value.([]byte); ok {
		return base64.StdEncoding.EncodeToString(b)
	}
	return fmt.Sprintf("%v", c.Value)
}

// patternsIntersect reports whether some text matches both patterns. A
// wildcard is taken to match any text, the empty text included, which errs
// on the side of reporting an overlap: a field of digits only, or of a fixed
// width, would match less.
func patternsIntersect(p, q []token) bool {
	type pos struct{ i, j int }
	seen := map[pos]bool{}
	var match func(i, j int) bool
	match = func(i, j int) bool {
		if i == len(p) && j == len(q) {
			return true
		}
		k := pos{i, j}
		if v, ok := seen[k]; ok {
			return v
		}
		seen[k] = false
		var ok bool
		switch {
		case i < len(p) && p[i].wildcard:
			// The wildcard of p stands for nothing more, or takes the next
			// token of q as well.
			ok = match(i+1, j) || (j < len(q) && match(i, j+1))
		case j < len(q) && q[j].wildcard:
			ok = match(i, j+1) || (i < len(p) && match(i+1, j))
		case i < len(p) && j < len(q):
			ok = p[i].char == q[j].char && match(i+1, j+1)
		}
		seen[k] = ok
		return ok
	}
	return match(0, 0)
}
