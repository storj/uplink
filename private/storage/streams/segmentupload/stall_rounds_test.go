// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package segmentupload

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"storj.io/common/pb"
	"storj.io/common/storj"
	"storj.io/uplink/private/stalldetection"
)

// TestStallsDoNotExhaustRetries uploads to nodes that are slow but healthy:
// each would store its piece, given time. Fewer of the first nodes are fast
// than the optimal threshold, and every node the exchanges hand out is slow.
// Stall detection cancels the slow pieces of every round, which then count
// as failed, but the segment must still upload once there are no retries
// left to spend on other nodes.
func TestStallsDoNotExhaustRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const slow = 20 * time.Millisecond

		beginSegment := makeBeginSegment(fastKind, fastKind, slowKind, slowKind)
		putter := &delayPutter{delays: map[nodeKind]time.Duration{fastKind: time.Millisecond, slowKind: slow}}
		upload, err := Begin(context.Background(), beginSegment, new(fakeSegment), &slowExchanger{}, putter, newWrappedScheduler(),
			&stalldetection.Config{
				BaseUploads:      1,
				Factor:           2,
				MinStallDuration: 5 * time.Millisecond, // less than slow
			})
		require.NoError(t, err)

		_, err = upload.Wait()
		require.NoError(t, err)
	})
}

// delayPutter stores a piece after a delay that depends on the kind of its
// node, unless it is cancelled first.
type delayPutter struct {
	delays map[nodeKind]time.Duration
}

func (p *delayPutter) PutPiece(longTailCtx, uploadCtx context.Context, limit *pb.AddressedOrderLimit, privateKey storj.PiecePrivateKey, data io.ReadCloser) (*pb.PieceHash, error) {
	if _, err := io.ReadAll(data); err != nil {
		return nil, err
	}
	var kind nodeKind
	kind[0] = limit.Limit.StorageNodeId[0]

	select {
	case <-time.After(p.delays[kind]):
		return &pb.PieceHash{PieceId: limit.Limit.PieceId}, nil
	case <-longTailCtx.Done():
		return nil, longTailCtx.Err()
	case <-uploadCtx.Done():
		return nil, uploadCtx.Err()
	}
}

// slowExchanger hands out slow nodes for the failed pieces.
type slowExchanger struct {
	mu        sync.Mutex
	exchanges int
}

func (e *slowExchanger) ExchangeLimits(ctx context.Context, segmentID storj.SegmentID, pieceNumbers []int) (storj.SegmentID, []*pb.AddressedOrderLimit, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.exchanges++

	if len(pieceNumbers) == 0 {
		return nil, nil, errors.New("nothing to exchange")
	}
	limits := makeLimits(fastKind, fastKind, slowKind, slowKind)
	for _, num := range pieceNumbers {
		limits[num].Limit.StorageNodeId = makeNodeID(100*e.exchanges+num, slowKind)
	}
	return segmentID, limits, nil
}
