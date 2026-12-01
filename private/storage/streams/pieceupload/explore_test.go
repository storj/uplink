// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package pieceupload

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"storj.io/common/pb"
	"storj.io/common/storj"
)

// TestExploreManager runs piece uploaders against a Manager, the way
// segmentupload does, in many random orders. Inside a synctest bubble every
// actor sleeps a random amount of fake time before each operation, so the
// seed decides the order operations happen in. Pieces succeed, fail or hang
// until cancelled by stall detection or the long tail at random, and limit
// exchanges fail at random. Every uploader must finish, with an error that
// explains why, and never hang.
func TestExploreManager(t *testing.T) {
	seeds := uint64(2000)
	if testing.Short() {
		seeds = 200
	}
	run := func(seed uint64) {
		var bad string
		synctest.Test(t, func(t *testing.T) {
			bad = exploreManager(seed)
		})
		if bad != "" {
			t.Fatalf("seed %d: %s", seed, bad)
		}
	}
	for seed := range seeds {
		run(seed)
	}

	// these seeds use up the exchanges while a piece hangs, which only
	// stall detection in the last round can then end.
	for _, seed := range []uint64{20810, 25281, 28136, 35458} {
		run(seed)
	}
}

func exploreManager(seed uint64) (bad string) {
	rng := rand.New(rand.NewPCG(seed, 0))
	pieces := 1 + rng.IntN(5)
	pause := func(rng *rand.Rand) { time.Sleep(time.Duration(1+rng.IntN(1000)) * time.Microsecond) }

	exchanger := &exploreExchanger{
		fakeExchanger: fakeExchanger{limits: map[byte][]*pb.AddressedOrderLimit{0: makeLimits(pieces)}},
		rng:           rand.New(rand.NewPCG(rng.Uint64(), 0)),
		failRate:      rng.IntN(3), // in 10
		pause:         pause,
	}
	manager := NewManager(exchanger, new(fakePieceReader), makeSegmentID(revision{0}), makeLimits(pieces))

	ctx := context.Background()
	longTailCtx, cancelLongTail := context.WithCancel(ctx)
	defer cancelLongTail()

	// hanging pieces need something to cancel them: stall detection, which
	// is always armed at some point, or the long tail.
	var helpers sync.WaitGroup
	stop := make(chan struct{})
	after := func(d time.Duration, fn func()) {
		helpers.Go(func() {
			select {
			case <-time.After(d):
				fn()
			case <-stop:
			}
		})
	}
	defer helpers.Wait()
	defer close(stop)

	stallManager := NewStallManager()
	maxDuration := time.Duration(1+rng.IntN(5)) * time.Millisecond
	after(time.Duration(rng.IntN(20))*time.Millisecond, func() { stallManager.SetMaxDuration(maxDuration) })
	cancelsLongTail := rng.IntN(3) == 0
	if cancelsLongTail {
		after(time.Duration(rng.IntN(20))*time.Millisecond, cancelLongTail)
	}

	type result struct {
		uploaded bool
		err      error
	}
	// segmentupload starts an uploader per piece, but an extra one checks
	// that the manager tells it when everything is uploaded.
	uploaders := pieces + rng.IntN(2)
	// sometimes no node is reachable, and the retries must run out.
	unreachable := rng.IntN(10) == 0
	results := make([]result, uploaders)
	var wg sync.WaitGroup
	for i := range uploaders {
		putter := &explorePutter{rng: rand.New(rand.NewPCG(rng.Uint64(), 0)), pause: pause, unreachable: unreachable}
		wg.Go(func() {
			pause(putter.rng)
			uploaded, _, _, _, err := UploadOne(longTailCtx, ctx, manager, putter, fakePrivateKey, stallManager)
			results[i] = result{uploaded, err}
		})
	}

	finished := make(chan struct{})
	go func() { wg.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(time.Hour):
		// let the uploaders exit, so that the bubble can end.
		cancelLongTail()
		<-finished
		return "uploaders hang"
	}

	uploaded := 0
	exchangeFailed := false
	for i, r := range results {
		switch {
		case r.uploaded:
			uploaded++
		case r.err == nil:
			// the long tail was cancelled.
			if !cancelsLongTail {
				return fmt.Sprintf("uploader %d stopped without an error", i)
			}
		case errors.As(r.err, new(OptimalThresholdError)):
			if !cancelsLongTail {
				return fmt.Sprintf("uploader %d: %v", i, r.err)
			}
		case errors.Is(r.err, ErrDone):
		case strings.Contains(r.err.Error(), "piece limit exchange failed"),
			strings.Contains(r.err.Error(), "too many retries"):
			exchangeFailed = true
		default:
			return fmt.Sprintf("uploader %d: unexpected error: %v", i, r.err)
		}
	}

	_, segmentResults := manager.Results()
	if len(segmentResults) != uploaded {
		return fmt.Sprintf("%d uploaders succeeded, but the manager has %d results", uploaded, len(segmentResults))
	}
	for i := 1; i < len(segmentResults); i++ {
		if segmentResults[i-1].PieceNum >= segmentResults[i].PieceNum {
			return fmt.Sprintf("piece %d has more than one result", segmentResults[i].PieceNum)
		}
	}
	if unreachable && uploaded > 0 {
		return "uploaded to an unreachable node"
	}
	if !cancelsLongTail && !exchangeFailed && uploaded != pieces {
		return fmt.Sprintf("only %d of %d pieces uploaded, without an error", uploaded, pieces)
	}
	return ""
}

// explorePutter succeeds, fails, or hangs until its context is cancelled,
// at random.
type explorePutter struct {
	mu          sync.Mutex // UploadOne retries with the same putter
	rng         *rand.Rand
	pause       func(*rand.Rand)
	unreachable bool
}

func (p *explorePutter) PutPiece(ctx, uploadCtx context.Context, limit *pb.AddressedOrderLimit, privateKey storj.PiecePrivateKey, data io.ReadCloser) (*pb.PieceHash, error) {
	p.mu.Lock()
	p.pause(p.rng)
	outcome := p.rng.IntN(4)
	p.mu.Unlock()
	if p.unreachable {
		outcome = 0
	}

	switch outcome {
	case 0:
		return nil, errors.New("piece failed")
	case 1:
		<-ctx.Done()
		return nil, ctx.Err()
	default:
		return &pb.PieceHash{PieceId: limit.Limit.PieceId}, nil
	}
}

// exploreExchanger exchanges limits like fakeExchanger, but fails at random.
type exploreExchanger struct {
	fakeExchanger
	rng      *rand.Rand // exchanges are serialized by the manager
	failRate int
	pause    func(*rand.Rand)
}

func (e *exploreExchanger) ExchangeLimits(ctx context.Context, segmentID storj.SegmentID, pieceNumbers []int) (storj.SegmentID, []*pb.AddressedOrderLimit, error) {
	e.pause(e.rng)
	if e.rng.IntN(10) < e.failRate {
		return nil, nil, errors.New("exchange failed")
	}
	return e.fakeExchanger.ExchangeLimits(ctx, segmentID, pieceNumbers)
}
