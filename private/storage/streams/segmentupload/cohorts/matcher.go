// Copyright (C) 2025 Storj Labs, Inc.
// See LICENSE for copying information.

package cohorts

import (
	"sync"

	"storj.io/common/pb"
)

// Matcher is a type that takes in some requirements and node tags and can be told when a node has
// succeeded and it will report if the set of successful nodes meets the requirements.
//
// The requirements are compiled once, and the tag values are numbered as they are first seen, so
// checking the requirements counts in slices rather than maps, and does not allocate once the
// values of the successful nodes have been seen.
type Matcher struct {
	mu        sync.Mutex
	rules     []rule
	tags      tagTable
	successes bitset
}

type ruleKind byte

const (
	ruleTrue ruleKind = iota // no requirement
	ruleLiteral
	ruleAnd
	ruleWithhold
)

type rule struct {
	kind     ruleKind
	min      int   // fewer successes never meet it
	children []int // and
	key      int   // withhold: tag key id
	amount   int   // withhold: values taken away
	child    int   // withhold

	counts []int // withhold scratch: successes per value id
}

// NewMatcher creates a new matcher with the given node tags and requirements.
func NewMatcher(reqs *pb.CohortRequirements, totalPieces int) *Matcher {
	m := &Matcher{}
	m.compile(reqs)
	m.tags.reserve(totalPieces)
	return m
}

// compile adds the rules of reqs, its root first, and returns its index.
func (m *Matcher) compile(reqs *pb.CohortRequirements) int {
	at := len(m.rules)
	m.rules = append(m.rules, rule{})

	var r rule
	switch req := reqs.GetRequirement().(type) {
	case *pb.CohortRequirements_Literal_:
		r = rule{kind: ruleLiteral, min: int(req.Literal.Value)}

	case *pb.CohortRequirements_And_:
		r = rule{kind: ruleAnd}
		for _, child := range req.And.Requirements {
			c := m.compile(child)
			r.children = append(r.children, c)
			r.min = max(r.min, m.rules[c].min)
		}

	case *pb.CohortRequirements_Withhold_:
		// the satellite sends the amount, a negative one withholds nothing
		r = rule{kind: ruleWithhold, key: m.tags.key(req.Withhold.TagKey), amount: max(0, int(req.Withhold.Amount))}
		r.child = m.compile(req.Withhold.Child)
		r.min = m.rules[r.child].min + r.amount // each failure must remove at least one
	}

	m.rules[at] = r
	return at
}

// Increment marks a node as successful.
func (m *Matcher) Increment(limit *pb.AddressedOrderLimit, node byte) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.successes.has(node) {
		m.successes.set(node)
		m.tags.learn(node, limit.GetTags())
	}
	return m.valid(0, &m.successes)
}

// valid reports whether the successes meet rule i.
func (m *Matcher) valid(i int, successes *bitset) bool {
	r := &m.rules[i]
	if successes.count() < r.min {
		return false
	}

	switch r.kind {
	case ruleAnd:
		for _, c := range r.children {
			if !m.valid(c, successes) {
				return false
			}
		}
	case ruleWithhold:
		return m.withhold(r, successes)
	}
	return true // a literal is its min
}

// withhold takes away the successes of the r.amount values of the key with the most successes,
// and checks the rest against the child.
func (m *Matcher) withhold(r *rule, successes *bitset) bool {
	values := m.tags.keys[r.key].values
	r.counts = append(r.counts[:0], make([]int, len(values)+1)...)
	for node := range successes.iter {
		r.counts[m.tags.value(node, r.key)]++
	}

	takeLargest(r.counts, values, r.amount)

	left := *successes
	for node := range successes.iter {
		if r.counts[m.tags.value(node, r.key)] < 0 {
			left.unset(node)
		}
	}
	return m.valid(r.child, &left)
}

// takeLargest marks the amount values with the most successes as taken away, by setting their
// counts to -1. counts is indexed by value id and values holds the value names by id-1. Ties go
// to the smallest name, so the result does not depend on the order values were seen. Successes
// without the tag, id 0, are never taken away.
func takeLargest(counts []int, values []string, amount int) {
	for range amount {
		top := 0
		for v := 1; v < len(counts); v++ {
			if counts[v] <= 0 {
				continue
			}
			if top == 0 || counts[v] > counts[top] ||
				(counts[v] == counts[top] && values[v-1] < values[top-1]) {
				top = v
			}
		}
		if top == 0 {
			return
		}
		counts[top] = -1
	}
}

// tagTable numbers the tag keys that the requirements use and their values, and keeps the value
// ids of each node's tags.
type tagTable struct {
	ids   map[string]int // key ids by name
	keys  []tagKey
	nodes []int32 // value id of each key, by node, len(keys) per node
}

type tagKey struct {
	name   string
	ids    map[string]int32 // value ids from 1, 0 is no value
	values []string         // value names by id-1
}

// key returns the id of the tag key name, numbering it when it is new.
func (t *tagTable) key(name string) int {
	if id, ok := t.ids[name]; ok {
		return id
	}
	if t.ids == nil {
		t.ids = map[string]int{}
	}
	t.ids[name] = len(t.keys)
	t.keys = append(t.keys, tagKey{name: name, ids: map[string]int32{}})
	return len(t.keys) - 1
}

// reserve makes room for the value ids of nodes nodes. It is called once all keys are known.
func (t *tagTable) reserve(nodes int) {
	t.nodes = make([]int32, nodes*len(t.keys))
}

// learn records the value ids of node's tags.
func (t *tagTable) learn(node byte, tags map[string][]byte) {
	if len(t.keys) == 0 {
		return
	}
	ids := t.nodes[int(node)*len(t.keys):][:len(t.keys)]
	for i := range t.keys {
		key := &t.keys[i]
		value := tags[key.name]
		if len(value) == 0 {
			ids[i] = 0
			continue
		}
		id, ok := key.ids[string(value)]
		if !ok {
			name := string(value)
			key.values = append(key.values, name)
			id = int32(len(key.values))
			key.ids[name] = id
		}
		ids[i] = id
	}
}

// value returns the value id of node's tag key.
func (t *tagTable) value(node byte, key int) int32 {
	return t.nodes[int(node)*len(t.keys)+key]
}
