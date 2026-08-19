// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package piecestore

import (
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"storj.io/common/pb"
	"storj.io/common/pb/picodrpc"
	"storj.io/common/testrand"
	"storj.io/drpc"
)

func testResponses() []struct {
	name string
	resp *pb.PieceDownloadResponse
} {
	return []struct {
		name string
		resp *pb.PieceDownloadResponse
	}{
		{"chunk", &pb.PieceDownloadResponse{
			Chunk: &pb.PieceDownloadResponse_Chunk{Offset: 1024, Data: testrand.Bytes(8192)},
		}},
		{"chunk at offset zero", &pb.PieceDownloadResponse{
			Chunk: &pb.PieceDownloadResponse_Chunk{Offset: 0, Data: testrand.Bytes(256)},
		}},
		{"empty chunk data", &pb.PieceDownloadResponse{
			Chunk: &pb.PieceDownloadResponse_Chunk{Offset: 512},
		}},
		{"chunk restored from trash", &pb.PieceDownloadResponse{
			Chunk:             &pb.PieceDownloadResponse_Chunk{Offset: 0, Data: testrand.Bytes(64)},
			RestoredFromTrash: true,
		}},
		{"restored from trash only", &pb.PieceDownloadResponse{RestoredFromTrash: true}},
		{"empty", &pb.PieceDownloadResponse{}},
		{"hash and limit", &pb.PieceDownloadResponse{
			Chunk: &pb.PieceDownloadResponse_Chunk{Offset: 0, Data: testrand.Bytes(128)},
			Hash: &pb.PieceHash{
				PieceId:   testrand.PieceID(),
				Hash:      testrand.Bytes(32),
				PieceSize: 1234,
			},
			Limit: &pb.OrderLimit{
				SerialNumber:  testrand.SerialNumber(),
				StorageNodeId: testrand.NodeID(),
				Limit:         4321,
			},
		}},
	}
}

// TestChunkDecoderMatchesGenerated checks that the decoder produces the same
// message the generated decoding does, on both its fast path and its
// fallback.
func TestChunkDecoderMatchesGenerated(t *testing.T) {
	for _, tt := range testResponses() {
		t.Run(tt.name, func(t *testing.T) {
			buf, err := picodrpc.Marshal(tt.resp)
			require.NoError(t, err)

			var want pb.PieceDownloadResponse
			require.NoError(t, picodrpc.Unmarshal(buf, &want))

			var dec chunkDecoder
			var got pb.PieceDownloadResponse
			require.NoError(t, dec.Unmarshal(buf, &got))

			assert.Equal(t, want.Chunk.GetOffset(), got.Chunk.GetOffset())
			assert.Equal(t, want.Chunk.GetData(), got.Chunk.GetData())
			assert.Equal(t, want.GetRestoredFromTrash(), got.GetRestoredFromTrash())
			assert.Equal(t, want.GetHash(), got.GetHash())
			assert.Equal(t, want.GetLimit(), got.GetLimit())
			assert.Equal(t, want.Chunk == nil, got.Chunk == nil)
		})
	}
}

// TestChunkDecoderReusesBuffer checks that decoding chunk after chunk neither
// allocates nor lets an earlier chunk change under the caller before the next
// one is decoded.
func TestChunkDecoderReusesBuffer(t *testing.T) {
	first := &pb.PieceDownloadResponse{
		Chunk: &pb.PieceDownloadResponse_Chunk{Offset: 0, Data: testrand.Bytes(4096)},
	}
	second := &pb.PieceDownloadResponse{
		Chunk: &pb.PieceDownloadResponse_Chunk{Offset: 4096, Data: testrand.Bytes(4096)},
	}

	firstBuf, err := picodrpc.Marshal(first)
	require.NoError(t, err)
	secondBuf, err := picodrpc.Marshal(second)
	require.NoError(t, err)

	var dec chunkDecoder
	var resp pb.PieceDownloadResponse

	require.NoError(t, dec.Unmarshal(firstBuf, &resp))
	assert.Equal(t, first.Chunk.Data, resp.Chunk.Data)

	buffer := &resp.Chunk.Data[0]

	require.NoError(t, dec.Unmarshal(secondBuf, &resp))
	assert.Equal(t, second.Chunk.Data, resp.Chunk.Data)
	assert.Equal(t, int64(4096), resp.Chunk.Offset)
	assert.Same(t, buffer, &resp.Chunk.Data[0], "chunk data must land in the reused buffer")

	big, err := picodrpc.Marshal(&pb.PieceDownloadResponse{
		Chunk: &pb.PieceDownloadResponse_Chunk{Data: testrand.Bytes(64 * 1024)},
	})
	require.NoError(t, err)

	require.NoError(t, dec.Unmarshal(big, &resp))

	allocs := testing.AllocsPerRun(100, func() {
		if err := dec.Unmarshal(big, &resp); err != nil {
			t.Fatal(err)
		}
	})

	// the picobuf decoder, and notably not the chunk data, which the
	// assertion above shows lands in the reused buffer. The count is what it
	// takes to decode a response, so it must not grow with the chunk size.
	const decoderScratchAllocs = 1
	assert.LessOrEqual(t, allocs, float64(decoderScratchAllocs), "decoding a chunk must not allocate beyond the decoder scratch")
}

// recordingStream is a downloadStream that also exposes MsgRecv, like the
// generated download client does.
type recordingStream struct {
	fakeDownloadStream
	buffers [][]byte
	recvs   int
}

func (s *recordingStream) MsgRecv(msg drpc.Message, enc drpc.Encoding) error {
	if s.recvs >= len(s.buffers) {
		return io.EOF
	}
	buf := s.buffers[s.recvs]
	s.recvs++
	return enc.Unmarshal(buf, msg)
}

func TestReuseResponses(t *testing.T) {
	t.Run("stream without MsgRecv is left alone", func(t *testing.T) {
		stream := &fakeDownloadStream{}
		assert.Same(t, downloadStream(stream), reuseResponses(stream))
	})

	t.Run("responses are decoded and reused", func(t *testing.T) {
		sent := []*pb.PieceDownloadResponse{
			{Chunk: &pb.PieceDownloadResponse_Chunk{Offset: 0, Data: testrand.Bytes(1024)}},
			{Chunk: &pb.PieceDownloadResponse_Chunk{Offset: 1024, Data: testrand.Bytes(1024)}},
		}

		underlying := &recordingStream{}
		for _, resp := range sent {
			buf, err := picodrpc.Marshal(resp)
			require.NoError(t, err)
			underlying.buffers = append(underlying.buffers, buf)
		}

		stream := reuseResponses(underlying)
		require.NotSame(t, downloadStream(underlying), stream)

		first, err := stream.Recv()
		require.NoError(t, err)
		assert.Equal(t, sent[0].Chunk.Data, first.Chunk.Data)

		second, err := stream.Recv()
		require.NoError(t, err)
		assert.Equal(t, sent[1].Chunk.Data, second.Chunk.Data)
		assert.Same(t, first, second, "the response message is reused")

		_, err = stream.Recv()
		assert.ErrorIs(t, err, io.EOF)
	})
}

// BenchmarkDecodeChunkResponse compares decoding a chunk response the way the
// generated client does with the reusing decoder.
func BenchmarkDecodeChunkResponse(b *testing.B) {
	buf, err := picodrpc.Marshal(&pb.PieceDownloadResponse{
		Chunk: &pb.PieceDownloadResponse_Chunk{Offset: 1 << 20, Data: testrand.Bytes(8192)},
	})
	require.NoError(b, err)

	b.Run("generated", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		b.ReportAllocs()
		for range b.N {
			resp := new(pb.PieceDownloadResponse)
			if err := picodrpc.Unmarshal(buf, resp); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("reusing", func(b *testing.B) {
		var dec chunkDecoder
		var resp pb.PieceDownloadResponse

		// warm the reused buffer, so that growing it once does not show up
		// as an allocation whose size depends on -benchtime.
		require.NoError(b, dec.Unmarshal(buf, &resp))

		b.SetBytes(int64(len(buf)))
		b.ReportAllocs()
		for range b.N {
			resp = pb.PieceDownloadResponse{}
			if err := dec.Unmarshal(buf, &resp); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// FuzzChunkDecoder checks the invariant the fast path relies on: whenever it
// claims to have decoded a response, the result is what the generated
// decoding would have produced.
func FuzzChunkDecoder(f *testing.F) {
	for _, tt := range testResponses() {
		buf, err := picodrpc.Marshal(tt.resp)
		require.NoError(f, err)
		f.Add(buf)
	}
	f.Add([]byte{})
	f.Add([]byte{0x0a, 0xff})
	f.Add([]byte{0x0a, 0x02, 0x08, 0x01})
	// a chunk followed by, and a chunk containing, a tag whose field number
	// is out of range, which older picobuf versions skipped without failing.
	f.Add([]byte("\n\x03\b\x800\xc9\xc9\xc9\xc90"))
	f.Add([]byte("\n\x07\b\x01\xc9\xc9\xc9\xc90"))

	f.Fuzz(func(t *testing.T, buf []byte) {
		var dec chunkDecoder
		var got pb.PieceDownloadResponse
		if !dec.unmarshalChunk(buf, &got) {
			return
		}

		var want pb.PieceDownloadResponse
		require.NoError(t, picodrpc.Unmarshal(buf, &want), "fast path accepted a message the generated decoding rejects")

		assert.Equal(t, want.Chunk.GetOffset(), got.Chunk.GetOffset())
		assert.Equal(t, want.Chunk.GetData(), got.Chunk.GetData())
		assert.Equal(t, want.GetRestoredFromTrash(), got.GetRestoredFromTrash())
		assert.Nil(t, want.GetHash())
		assert.Nil(t, want.GetLimit())
	})
}
