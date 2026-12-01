// Copyright (C) 2025 Storj Labs, Inc.
// See LICENSE for copying information.

package cohorts

import (
	"cmp"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeebo/mwc"

	"storj.io/common/pb"
)

func TestMatcher_Increment_Literal(t *testing.T) {
	tags := []map[string]string{
		{"dc": "dc-1"},
		{"dc": "dc-1"},
		{"dc": "dc-2"},
	}

	m := NewMatcher(makeLit(2), len(tags))

	// First increment should not satisfy
	require.False(t, m.Increment(lim(tags[0]), 0))

	// Second increment should satisfy
	require.True(t, m.Increment(lim(tags[1]), 1))
}

func TestMatcher_Increment_And(t *testing.T) {
	tags := []map[string]string{
		{"dc": "dc-1"},
		{"dc": "dc-1"},
		{"dc": "dc-2"},
		{"dc": "dc-2"},
	}

	m := NewMatcher(makeAnd(makeLit(2), makeLit(3)), len(tags))

	// Need at least 3 to satisfy both requirements
	require.False(t, m.Increment(lim(tags[0]), 0))
	require.False(t, m.Increment(lim(tags[1]), 1))
	require.True(t, m.Increment(lim(tags[2]), 2))
}

func TestMatcher_Increment_Withhold(t *testing.T) {
	tags := []map[string]string{
		{"dc": "dc-1"},
		{"dc": "dc-1"},
		{"dc": "dc-1"},
		{"dc": "dc-2"},
		{"dc": "dc-2"},
	}

	// Need 3 total, but withhold 1 dc (the top one)
	m := NewMatcher(makeWithhold("dc", 1, makeLit(2)), len(tags))

	// Add 3 from dc-1 (top dc will be withheld)
	require.False(t, m.Increment(lim(tags[0]), 0))
	require.False(t, m.Increment(lim(tags[1]), 1))
	require.False(t, m.Increment(lim(tags[2]), 2))

	// Add 2 from dc-2, now we have enough after withholding dc-1
	require.False(t, m.Increment(lim(tags[3]), 3))
	require.True(t, m.Increment(lim(tags[4]), 4))
}

func TestMatcher_Increment_WithholdLargest(t *testing.T) {
	// regions a, b and c hold 5, 4 and 3 pieces.
	var tags []map[string]string
	for _, region := range []string{"a", "a", "a", "a", "a", "b", "b", "b", "b", "c", "c", "c"} {
		tags = append(tags, map[string]string{"region": region})
	}

	// which values are withheld must not depend on map iteration order, so
	// check many times.
	for range 1000 {
		// without a and b only 3 pieces are left, so 4 is never met.
		m := NewMatcher(makeWithhold("region", 2, makeLit(4)), len(tags))
		for i, tag := range tags {
			require.False(t, m.Increment(lim(tag), byte(i)))
		}

		// but 3 is met with the last piece.
		m = NewMatcher(makeWithhold("region", 2, makeLit(3)), len(tags))
		for i, tag := range tags {
			require.Equal(t, i == len(tags)-1, m.Increment(lim(tag), byte(i)))
		}
	}
}

func TestMatcher_Increment_WithholdNegative(t *testing.T) {
	// a negative amount from the satellite withholds nothing.
	m := NewMatcher(makeWithhold("dc", -1, makeLit(1)), 1)
	require.True(t, m.Increment(lim(map[string]string{"dc": "dc-1"}), 0))
}

func TestTakeLargest(t *testing.T) {
	values := []string{"c", "a", "b", "d"} // ids 1 to 4, in the order they were seen
	for _, test := range []struct {
		counts []int
		amount int
		want   []int
	}{
		{counts: []int{9, 3, 5, 4, 0}, amount: 2, want: []int{9, 3, -1, -1, 0}},
		{counts: []int{9, 3, 5, 4, 0}, amount: 0, want: []int{9, 3, 5, 4, 0}},
		// ties go to the smallest name, not the first seen.
		{counts: []int{0, 2, 2, 2, 0}, amount: 1, want: []int{0, 2, -1, 2, 0}},
		// values without successes and successes without a value are never taken away.
		{counts: []int{7, 1, 0, 0, 0}, amount: 3, want: []int{7, -1, 0, 0, 0}},
	} {
		counts := slices.Clone(test.counts)
		takeLargest(counts, values, test.amount)
		require.Equal(t, test.want, counts, "counts %v amount %d", test.counts, test.amount)
	}
}

func TestMatcher_Increment_SameNode(t *testing.T) {
	tags := []map[string]string{
		{"dc": "dc-1"},
		{"dc": "dc-1"},
	}

	m := NewMatcher(makeLit(2), len(tags))

	// First increment should not satisfy
	require.False(t, m.Increment(lim(tags[0]), 0))

	// Same node again should still not be satisfied
	require.False(t, m.Increment(lim(tags[0]), 0))
}

func TestMatcher_Empty_Requirements(t *testing.T) {
	tags := []map[string]string{
		{"dc": "dc-1"},
	}

	{ // Empty requirements should never be satisfied
		m := NewMatcher(&pb.CohortRequirements{}, len(tags))
		require.True(t, m.Increment(lim(tags[0]), 0))
	}

	{ // Nil requirements should always be satisfied
		m := NewMatcher(nil, len(tags))
		require.True(t, m.Increment(lim(tags[0]), 0))
	}
}

func BenchmarkMatcher_Valid(b *testing.B) {
	const (
		numDC    byte = 3
		numRack  byte = 10
		numNodes byte = 4

		totalNodes = int(numDC * numRack * numNodes)
	)

	var tags []map[string]string
	for dc := range numDC {
		for rack := range numRack {
			for range numNodes {
				tags = append(tags, map[string]string{
					"dc":   fmt.Sprintf("dc-%d", dc),
					"rack": fmt.Sprintf("dc-%d-rack-%d", dc, rack),
				})
			}
		}
	}

	limits := make([]*pb.AddressedOrderLimit, len(tags))
	for i, tag := range tags {
		limits[i] = lim(tag)
	}

	b.ReportAllocs()

loop:
	for i := 0; i < b.N; i++ {
		m := NewMatcher(makeAnd(
			makeWithhold("dc", 1, makeWithhold("rack", 3, makeLit(28))),
			makeLit(49),
		), totalNodes)

		for range 1000 {
			n := byte(mwc.Intn(totalNodes))
			if !m.successes.has(n) && m.Increment(limits[n], n) {
				continue loop
			}
		}

		b.Fatal("failed to satisfy")
	}
}

// TestMatcher_MatchesReference compares the matcher to a direct evaluation of random requirements
// on random sets of pieces.
func TestMatcher_MatchesReference(t *testing.T) {
	for seed := range uint64(2000) {
		rng := rand.New(rand.NewPCG(seed, 6))
		reqs := randomRequirements(rng, 3)
		limits := randomLimits(rng, 10)

		m := NewMatcher(reqs, len(limits))
		var successes []*pb.AddressedOrderLimit
		for _, node := range rng.Perm(len(limits)) {
			successes = append(successes, limits[node])
			got := m.Increment(limits[node], byte(node))
			require.Equal(t, reference(reqs, successes), got, "seed %d", seed)
		}
	}
}

// TestMatcher_DoesNotAllocate checks that once the matcher has seen the nodes, checking the
// requirements allocates nothing.
func TestMatcher_DoesNotAllocate(t *testing.T) {
	limits := randomLimits(rand.New(rand.NewPCG(1, 1)), 110)
	m := NewMatcher(makeAnd(makeLit(60), makeWithhold("region", 2, makeWithhold("rack", 1, makeLit(40)))), len(limits))
	for node, limit := range limits {
		m.Increment(limit, byte(node))
	}
	require.Zero(t, testing.AllocsPerRun(100, func() { m.Increment(limits[0], 0) }))
}

// reference evaluates reqs on the successes directly: withhold takes away the successes of the
// amount values with the most successes, ties going to the smallest value.
func reference(reqs *pb.CohortRequirements, successes []*pb.AddressedOrderLimit) bool {
	switch req := reqs.GetRequirement().(type) {
	case *pb.CohortRequirements_Literal_:
		return len(successes) >= int(req.Literal.Value)
	case *pb.CohortRequirements_And_:
		for _, child := range req.And.Requirements {
			if !reference(child, successes) {
				return false
			}
		}
		return true
	case *pb.CohortRequirements_Withhold_:
		counts := map[string]int{}
		for _, limit := range successes {
			if value := string(limit.Tags[req.Withhold.TagKey]); value != "" {
				counts[value]++
			}
		}
		values := slices.Collect(maps.Keys(counts))
		slices.SortFunc(values, func(a, b string) int {
			return cmp.Or(cmp.Compare(counts[b], counts[a]), strings.Compare(a, b))
		})
		withheld := values[:min(int(req.Withhold.Amount), len(values))]

		var left []*pb.AddressedOrderLimit
		for _, limit := range successes {
			if !slices.Contains(withheld, string(limit.Tags[req.Withhold.TagKey])) {
				left = append(left, limit)
			}
		}
		// each value taken away is assumed to take away at least one success, even when there
		// are fewer values than amount.
		return len(successes) >= referenceMin(reqs) && reference(req.Withhold.Child, left)
	default:
		return true
	}
}

func referenceMin(reqs *pb.CohortRequirements) int {
	switch req := reqs.GetRequirement().(type) {
	case *pb.CohortRequirements_Literal_:
		return int(req.Literal.Value)
	case *pb.CohortRequirements_And_:
		m := 0
		for _, child := range req.And.Requirements {
			m = max(m, referenceMin(child))
		}
		return m
	case *pb.CohortRequirements_Withhold_:
		return referenceMin(req.Withhold.Child) + int(req.Withhold.Amount)
	default:
		return 0
	}
}

func randomRequirements(rng *rand.Rand, depth int) *pb.CohortRequirements {
	switch k := rng.IntN(3); {
	case depth == 0 || k == 0:
		return makeLit(rng.IntN(9))
	case k == 1:
		var reqs []*pb.CohortRequirements
		for range 1 + rng.IntN(3) {
			reqs = append(reqs, randomRequirements(rng, depth-1))
		}
		return makeAnd(reqs...)
	default:
		return makeWithhold([]string{"region", "rack"}[rng.IntN(2)], rng.IntN(4), randomRequirements(rng, depth-1))
	}
}

func randomLimits(rng *rand.Rand, n int) []*pb.AddressedOrderLimit {
	limits := make([]*pb.AddressedOrderLimit, n)
	values := []string{"", "a", "b", "c"}
	for num := range limits {
		tags := map[string]string{}
		for _, key := range []string{"region", "rack"} {
			if v := values[rng.IntN(len(values))]; v != "" {
				tags[key] = v
			}
		}
		limits[num] = lim(tags)
	}
	return limits
}

//
// helpers
//

func lim(tags map[string]string) *pb.AddressedOrderLimit {
	limit := &pb.AddressedOrderLimit{Tags: map[string][]byte{}}
	for k, v := range tags {
		limit.Tags[k] = []byte(v)
	}
	return limit
}

func makeAnd(reqs ...*pb.CohortRequirements) *pb.CohortRequirements {
	return &pb.CohortRequirements{
		Requirement: &pb.CohortRequirements_And_{
			And: &pb.CohortRequirements_And{
				Requirements: reqs,
			},
		},
	}
}

func makeLit(n int) *pb.CohortRequirements {
	return &pb.CohortRequirements{
		Requirement: &pb.CohortRequirements_Literal_{
			Literal: &pb.CohortRequirements_Literal{
				Value: int32(n),
			},
		},
	}
}

func makeWithhold(key string, n int, child *pb.CohortRequirements) *pb.CohortRequirements {
	return &pb.CohortRequirements{
		Requirement: &pb.CohortRequirements_Withhold_{
			Withhold: &pb.CohortRequirements_Withhold{
				TagKey: key,
				Amount: int32(n),
				Child:  child,
			},
		},
	}
}
