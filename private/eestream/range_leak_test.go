// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package eestream_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"

	"storj.io/common/ranger"
	"storj.io/infectious"
	"storj.io/uplink/private/eestream"
)

// failingRanger is a piece that cannot be read.
type failingRanger struct{ size int64 }

func (r failingRanger) Size() int64 { return r.size }

func (r failingRanger) Range(ctx context.Context, offset, length int64) (io.ReadCloser, error) {
	return nil, errors.New("node is gone")
}

// A Range that fails while skipping to an offset within its first stripe
// leaves no goroutines behind. synctest fails the test if any are still
// blocked when it ends.
func TestDecodedRangerFailingRangeLeavesNothingRunning(t *testing.T) {
	// monkit starts a global ticker on first use, which must not happen in
	// the bubble
	failRange(t)
	synctest.Test(t, failRange)
}

func failRange(t *testing.T) {
	fc, err := infectious.NewFEC(2, 4)
	if err != nil {
		t.Fatal(err)
	}
	rs, err := eestream.NewRedundancyStrategy(eestream.NewRSScheme(fc, 1024), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	rrs := map[int]ranger.Ranger{}
	for i := range 4 {
		rrs[i] = failingRanger{size: 4 * 1024}
	}
	rr, err := eestream.Decode(rrs, rs, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rr.Range(context.Background(), 1, 10); err == nil {
		t.Fatal("expected an error")
	}
}
