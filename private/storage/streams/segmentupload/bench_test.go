// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package segmentupload

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"storj.io/common/memory"
	"storj.io/common/pb"
	"storj.io/common/storj"
	"storj.io/common/testrand"
	"storj.io/uplink/private/eestream"
	"storj.io/uplink/private/eestream/scheduler"
	"storj.io/uplink/private/metaclient"
	"storj.io/uplink/private/storage/streams/buffer"
	"storj.io/uplink/private/storage/streams/splitter"
)

// BenchmarkUploadSegment measures reading and erasure encoding pieces from a
// segment buffer, as Begin does, with piece putters that discard the data.
// Network and piecestore costs are left out; see piecestore.BenchmarkUploadWrite.
func BenchmarkUploadSegment(b *testing.B) {
	rs, err := eestream.NewRedundancyStrategyFromStorj(storj.RedundancyScheme{
		Algorithm:      storj.ReedSolomon,
		ShareSize:      256,
		RequiredShares: 29,
		RepairShares:   35,
		OptimalShares:  65,
		TotalShares:    110,
	})
	require.NoError(b, err)

	for _, size := range []memory.Size{memory.MiB, 64 * memory.MiB} {
		b.Run(size.String(), func(b *testing.B) {
			data := testrand.BytesInt(size.Int())
			begin := &metaclient.BeginSegmentResponse{
				SegmentID:          fakeSegmentID,
				RedundancyStrategy: rs,
				PiecePrivateKey:    fakePrivateKey,
				Limits:             makeLimits(make([]nodeKind, rs.TotalCount())...),
			}
			sched := scheduler.New(scheduler.Options{MaximumConcurrent: rs.TotalCount()})

			b.SetBytes(size.Int64())
			b.ReportAllocs()
			for b.Loop() {
				buf := buffer.New(buffer.NewChunkBackend(size.Int64()), size.Int64())
				_, err := buf.Write(data)
				require.NoError(b, err)
				buf.DoneWriting(nil)

				upload, err := Begin(context.Background(), begin, &benchSegment{buf: buf},
					fakeLimitsExchanger{}, discardPiecePutter{}, sched, nil)
				require.NoError(b, err)
				_, err = upload.Wait()
				require.NoError(b, err)
			}
		})
	}
}

type benchSegment struct {
	splitter.Segment
	buf *buffer.Buffer
}

func (s *benchSegment) Position() metaclient.SegmentPosition { return metaclient.SegmentPosition{} }
func (s *benchSegment) Reader() io.Reader                    { return s.buf.Reader() }
func (s *benchSegment) DoneReading(err error)                { s.buf.DoneReading(err) }
func (s *benchSegment) Finalize() *splitter.SegmentInfo      { return fakeSegmentInfo }

// discardPiecePutter reads the piece in 64 KiB chunks, matching the default
// piecestore upload buffer size.
type discardPiecePutter struct{}

var putterBuffers = sync.Pool{New: func() any { return new([64 << 10]byte) }}

func (discardPiecePutter) PutPiece(longTailCtx, uploadCtx context.Context, limit *pb.AddressedOrderLimit, privateKey storj.PiecePrivateKey, data io.ReadCloser) (*pb.PieceHash, error) {
	buf := putterBuffers.Get().(*[64 << 10]byte)
	defer putterBuffers.Put(buf)
	for {
		_, err := io.ReadFull(data, buf[:])
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return &pb.PieceHash{PieceId: limit.Limit.PieceId}, nil
		}
		if err != nil {
			return nil, err
		}
	}
}
