package ddbgen

import (
	"encoding/base64"
	"fmt"
	"math/big"
	"slices"
	"strings"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/keyfmt"
	"github.com/acksell/bezos/dynamodb/table"
)

// checkTableDefinitions finds the tables that two indexes define in
// different ways: under one name, with other key attributes, GSIs or TTL
// attribute. The checks and the generated code go by the name of a table,
// so they would take the two for one table.
func checkTableDefinitions(infos []indexInfo) error {
	first := map[string]indexInfo{}
	var problems []string
	for _, info := range infos {
		other, ok := first[info.TableName]
		if !ok {
			first[info.TableName] = info
			continue
		}
		if !sameTable(other.Table, info.Table) {
			problems = append(problems, fmt.Sprintf("table %q: the indexes of %s and %s use table definitions of that name that differ",
				info.TableName, other.EntityType, info.EntityType))
		}
	}
	if len(problems) == 0 {
		return nil
	}
	return fmt.Errorf("tables that are defined in more than one way:\n  %s\n\n"+
		"Use one table definition for all the entities of a table: the same key attributes, GSIs and TTL attribute.",
		strings.Join(problems, "\n  "))
}

// sameTable reports whether a and b give a table the same key attributes,
// GSIs and TTL attribute.
func sameTable(a, b table.TableDefinition) bool {
	return a.KeyDefinitions == b.KeyDefinitions && a.TimeToLiveKey == b.TimeToLiveKey && slices.Equal(a.GSIs, b.GSIs)
}

// checkUndeclaredGSIs finds the entities whose items are in a GSI that their
// index does not declare: they store the key attributes of the GSI in fields
// of their own. checkKeyOverlaps knows the keys of an entity in a GSI only
// from its declaration, so it cannot tell whether the queries of other
// entities on that GSI read those items.
func checkUndeclaredGSIs(infos []indexInfo) error {
	var problems []string
	var example string
	for _, info := range infos {
		for _, gsi := range info.UndeclaredGSIs {
			quoted := make([]string, len(gsi.Attributes))
			for i, attr := range gsi.Attributes {
				quoted[i] = fmt.Sprintf("%q", attr)
			}
			what := "the partition key attribute"
			if len(gsi.Attributes) > 1 {
				what = "the key attributes"
			}
			problems = append(problems, fmt.Sprintf("%s stores %s, %s of %s",
				info.EntityType, strings.Join(quoted, " and "), what, keyspace{Table: info.TableName, GSI: gsi.Name}))
			if example == "" {
				example = gsi.Field
			}
		}
	}
	if len(problems) == 0 {
		return nil
	}
	return fmt.Errorf("entities whose items are in a GSI that their PrimaryIndex does not declare:\n  %s\n\n"+
		"DynamoDB puts every item that has the key attributes of a GSI in that GSI, where the queries of other entities can read it.\n"+
		"Fix each entity in one of these ways:\n"+
		"  1. If its items belong in the GSI, declare the GSI in Secondary of its PrimaryIndex, and say how its keys there are built, as PartitionKey and SortKey do for the table:\n"+
		"       index.SecondaryIndex{GSI: ..., Partition: keyfmt.String(\"EMAIL#{email}\"), Sort: keyfmt.String(\"USER#{id}\").Ptr()}\n"+
		"     The generated puts then write those keys. Remove the fields from the struct: a put overwrites what they hold.\n"+
		"     To keep a field as the key, use keyfmt.FromField, such as keyfmt.FromField(%q).\n"+
		"  2. If its items do not belong in the GSI, remove the fields from the struct, or store them under other attribute names",
		strings.Join(problems, "\n  "), example)
}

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
	Partition     keyfmt.ValDef
	Sort          *keyfmt.ValDef
	Discriminator *index.Discriminator
	AllowOverlap  bool
	// NoQueries is set for an entity whose items are in a GSI that it does
	// not declare. It has no typed queries of that GSI.
	NoQueries bool
}

// checkKeyOverlaps finds the entities whose typed reads can come across the
// items of another entity in a table or GSI: their keys can coincide, or
// the query of a whole partition of one reads sort keys the other's items
// can have. Such an entity needs a sort key prefix of its own, or a
// discriminator, or AllowAmbiguousKeys to accept it. An entity whose
// discriminator filters out the other's items gets a warning, since those
// items are still read.
func checkKeyOverlaps(infos []indexInfo) (warnings []string, err error) {
	spaces := map[keyspace][]keyUser{}
	var order []keyspace
	add := func(k keyspace, u keyUser) {
		if _, ok := spaces[k]; !ok {
			order = append(order, k)
		}
		spaces[k] = append(spaces[k], u)
	}
	for _, info := range infos {
		add(keyspace{Table: info.TableName}, tableKeyUser(info))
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

	// A GSI whose keys are all key attributes of the table holds every item
	// of the table, also the items of entities that do not declare it.
	for _, info := range infos {
		for _, gsi := range info.GSIs {
			k := keyspace{Table: info.TableName, GSI: gsi.Name}
			for _, other := range infos {
				if other.TableName != info.TableName || slices.ContainsFunc(spaces[k], func(u keyUser) bool { return u.Entity == other.EntityType }) {
					continue
				}
				partition, ok := tableKeyPattern(other, gsi.Keys.PartitionKey.Name)
				if !ok {
					continue
				}
				sort, ok := tableKeyPattern(other, gsi.Keys.SortKey.Name)
				if !ok && gsi.Keys.SortKey.Name != "" {
					continue
				}
				user := keyUser{
					Entity:        other.EntityType,
					Sort:          sort,
					Discriminator: other.Discriminator,
					AllowOverlap:  other.AllowAmbiguousKeys,
					NoQueries:     true,
				}
				if partition != nil {
					user.Partition = *partition
				}
				add(k, user)
			}
		}
	}

	var problems []string
	for _, k := range order {
		users := spaces[k]
		for i := 0; i < len(users); i++ {
			for j := i + 1; j < len(users); j++ {
				a, b := users[i], users[j]
				if a.NoQueries && b.NoQueries {
					continue
				}
				coincide := keysCanCoincide(a, b)
				reachAB, reachBA := queryReaches(a, b), queryReaches(b, a)
				if !coincide && !reachAB && !reachBA {
					continue
				}
				if a.Discriminator != nil && b.Discriminator != nil && a.Discriminator.Same(*b.Discriminator) {
					problems = append(problems, fmt.Sprintf(
						"%s: %s and %s use the same discriminator, %s = %v, and %s; give them different values (AllowAmbiguousKeys does not cover two entities that mark their items the same way)",
						k, a.Entity, b.Entity, a.Discriminator.Attribute, a.Discriminator.Equals, meeting(a, b, coincide)))
					continue
				}
				if coincide {
					var unsafe []string
					for _, pair := range [][2]keyUser{{a, b}, {b, a}} {
						x, other := pair[0], pair[1]
						if !x.NoQueries && !x.AllowOverlap && !distinguished(x, other) {
							unsafe = append(unsafe, x.Entity)
						}
					}
					if len(unsafe) > 0 {
						problems = append(problems, fmt.Sprintf(
							"%s: the keys of %s and %s can coincide (%s and %s); the typed reads of %s cannot tell the items apart",
							k, a.Entity, b.Entity, describeKey(a), describeKey(b), strings.Join(unsafe, " and ")))
					}
				}
				for _, pair := range [][2]keyUser{{a, b}, {b, a}} {
					x, other := pair[0], pair[1]
					if !queryReaches(x, other) {
						continue
					}
					switch {
					case distinguished(x, other):
						warnings = append(warnings, fmt.Sprintf(
							"warning: %s: %s, %s; its discriminator filters those items out, but they still consume read capacity.\n"+
								"  A sort key that begins with text of its own avoids reading them.\n",
							k, describeQuery(x), describeReach(other)))
					case !coincide && !x.AllowOverlap:
						// A coincidence is reported above.
						problems = append(problems, fmt.Sprintf(
							"%s: %s, %s; its typed reads cannot tell those items apart",
							k, describeQuery(x), describeReach(other)))
					}
				}
			}
		}
	}
	if len(problems) == 0 {
		return warnings, nil
	}
	return warnings, fmt.Errorf("entities whose typed reads can return the items of another entity:\n  %s\n\n"+
		"Fix each entity whose typed reads cannot tell the items apart, in one of these ways, best first:\n"+
		"  1. Give its keys a beginning of their own, such as the sort keys \"ORDER#{id}\" and \"NOTE#{id}\":\n"+
		"     its queries then read only its own items.\n"+
		"  2. Declare a discriminator on its index:\n"+
		"       Discriminator: {Attribute: \"type\", Equals: \"order\"},\n"+
		"     Its queries then filter out the other items, which still consume read capacity.\n"+
		"  3. Set AllowAmbiguousKeys: true on its index to accept that its typed reads may decode the other items",
		strings.Join(problems, "\n  "))
}

// tableKeyPattern returns how the entity of info builds the key attribute
// of its table named attribute. ok is false when the table has no key
// attribute of that name.
func tableKeyPattern(info indexInfo, attribute string) (pattern *keyfmt.ValDef, ok bool) {
	switch {
	case attribute == "":
		return nil, false
	case attribute == info.PKDefName:
		return &info.PartitionKey, true
	case attribute == info.SKDefName:
		return info.SortKey, true
	}
	return nil, false
}

// tableKeyUser is the use an entity makes of the primary key of its table.
func tableKeyUser(info indexInfo) keyUser {
	return keyUser{
		Entity:        info.EntityType,
		Partition:     info.PartitionKey,
		Sort:          info.SortKey,
		Discriminator: info.Discriminator,
		AllowOverlap:  info.AllowAmbiguousKeys,
	}
}

// meeting says where the items of a and b can meet.
func meeting(a, b keyUser, coincide bool) string {
	if coincide {
		return fmt.Sprintf("their keys can coincide (%s and %s)", describeKey(a), describeKey(b))
	}
	if queryReaches(a, b) {
		return describeQuery(a) + ", " + describeReach(b)
	}
	return describeQuery(b) + ", " + describeReach(a)
}

// describeQuery says which sort keys a query of a whole partition of x reads.
func describeQuery(x keyUser) string {
	switch fixed, exact := queryText(x.Sort); {
	case exact:
		return fmt.Sprintf("a partition query of %s reads the sort key %q", x.Entity, fixed)
	case fixed != "":
		return fmt.Sprintf("a partition query of %s reads the sort keys that begin with %q", x.Entity, fixed)
	}
	return fmt.Sprintf("a partition query of %s reads every item of the partition", x.Entity)
}

func describeReach(other keyUser) string {
	return fmt.Sprintf("which can include items of %s (%s)", other.Entity, describeKey(other))
}

// queryReaches reports whether the query of a whole partition of x, as
// generated code builds it, can read an item of other: their partition
// keys can coincide, and other's sort key can match the query's sort key
// condition.
func queryReaches(x, other keyUser) bool {
	if x.NoQueries || !patternsIntersect(tokensOf(&x.Partition), tokensOf(&other.Partition)) {
		return false
	}
	fixed, exact := queryText(x.Sort)
	q := literalTokens(fixed)
	if !exact {
		q = append(q, token{wildcard: true})
	}
	return patternsIntersect(q, tokensOf(other.Sort))
}

// queryText is the fixed text a generated partition query limits sort keys
// to: the whole key when it is constant (exact), else its literal
// beginning, which is empty when it has none.
func queryText(vd *keyfmt.ValDef) (fixed string, exact bool) {
	switch {
	case vd == nil || vd.IsZero():
		return "", false
	case vd.Const != nil:
		return constText(vd.Const), true
	case vd.FromField != "":
		return "", false
	case vd.Format.IsConstant():
		return vd.Format.Raw, true
	}
	return vd.Format.LiteralPrefix(), false
}

// distinguished reports whether the typed reads of x can tell its items
// apart from those of other: x declares a discriminator, and other does not
// declare the same one. An item of other that holds x's value anyway is the
// user's mistake.
func distinguished(x, other keyUser) bool {
	return x.Discriminator != nil && (other.Discriminator == nil || !x.Discriminator.Same(*other.Discriminator))
}

func describeKey(u keyUser) string {
	s := patternText(&u.Partition)
	if u.Sort != nil {
		s += " / " + patternText(u.Sort)
	}
	return s
}

func patternText(vd *keyfmt.ValDef) string {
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

func tokensOf(vd *keyfmt.ValDef) []token {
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

func constText(c *keyfmt.ConstValue) string {
	if b, ok := c.Value.([]byte); ok {
		return base64.StdEncoding.EncodeToString(b)
	}
	if c.Kind == keyfmt.SpecKindN {
		// 1e6 and 1000000 are the same number to DynamoDB.
		if r, ok := new(big.Rat).SetString(fmt.Sprint(c.Value)); ok {
			return r.RatString()
		}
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
