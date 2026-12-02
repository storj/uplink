// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package eestream_test

import (
	"context"
	"io"
	"math/rand"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"storj.io/common/memory"
	"storj.io/common/ranger"
	"storj.io/common/storj"
	"storj.io/common/testrand"
	"storj.io/uplink/private/eestream"
)

// BenchmarkDownloadSegment measures decoding a segment from in-memory pieces,
// as ecclient.Get does, without the network. Like a real download it uses more
// pieces than required, most of them parity, since nodes are picked arbitrarily.
func BenchmarkDownloadSegment(b *testing.B) {
	for _, size := range []memory.Size{memory.MiB, 64 * memory.MiB} {
		b.Run(size.String(), func(b *testing.B) {
			b.Run("serial", func(b *testing.B) { benchmarkDownloadSegment(b, size, 1) })
			b.Run("parallel", func(b *testing.B) { benchmarkDownloadSegment(b, size, runtime.GOMAXPROCS(0)) })
		})
	}
}

func benchmarkDownloadSegment(b *testing.B, size memory.Size, parallelism int) {
	data, rr := encodeSegment(b, size.Int(), parallelism)

	buf := make([]byte, 32<<10)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		r, err := rr.Range(context.Background(), 0, rr.Size())
		require.NoError(b, err)
		n, err := io.CopyBuffer(io.Discard, r, buf)
		require.NoError(b, err)
		require.Equal(b, int64(len(data)), n)
		require.NoError(b, r.Close())
	}
}

// TestDownloadSegment checks that a segment large enough to be decoded by
// several goroutines at once decodes to its data.
func TestDownloadSegment(t *testing.T) {
	data, rr := encodeSegment(t, 3*memory.MiB.Int()+12345, 4)

	r, err := rr.Range(context.Background(), 0, rr.Size())
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.Equal(t, data, got)
}

// encodeSegment encodes about size bytes of random data, rounded down to whole
// stripes, and returns the data and a ranger decoding it from some of its
// pieces, most of them parity, with the given parallelism.
func encodeSegment(tb testing.TB, size, parallelism int) ([]byte, ranger.Ranger) {
	rs, err := eestream.NewRedundancyStrategyFromStorj(storj.RedundancyScheme{
		Algorithm:      storj.ReedSolomon,
		ShareSize:      256,
		RequiredShares: 29,
		RepairShares:   35,
		OptimalShares:  65,
		TotalShares:    110,
	})
	require.NoError(tb, err)
	const downloaded = 39

	stripes := size / rs.StripeSize()
	data := testrand.BytesInt(stripes * rs.StripeSize())

	nums := rand.New(rand.NewSource(1)).Perm(rs.TotalCount())[:downloaded]
	pieces := make(map[int][]byte, downloaded)
	for _, num := range nums {
		pieces[num] = make([]byte, 0, stripes*rs.ErasureShareSize())
	}
	for off := 0; off < len(data); off += rs.StripeSize() {
		require.NoError(tb, rs.Encode(data[off:off+rs.StripeSize()], func(num int, share []byte) {
			if piece, ok := pieces[num]; ok {
				pieces[num] = append(piece, share...)
			}
		}))
	}

	rrs := make(map[int]ranger.Ranger, downloaded)
	for num, piece := range pieces {
		rrs[num] = ranger.ByteRanger(piece)
	}
	rr, err := eestream.DecodeParallel(rrs, rs, 0, false, parallelism)
	require.NoError(tb, err)
	return data, rr
}
