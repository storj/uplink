// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package piecestore

import (
	"storj.io/common/pb"
	"storj.io/drpc"
	"storj.io/picobuf"
)

// Field numbers of PieceDownloadResponse and its Chunk, from piecestore2.proto.
// The hash and limit fields, 2 and 3, are only sent for repair downloads and
// are left to the generated decoding.
const (
	responseChunkField             = 1
	responseRestoredFromTrashField = 4

	chunkOffsetField = 1
	chunkDataField   = 2
)

// Protobuf wire types of the fields above, as picobuf.Decoder.MatchField takes
// them.
const (
	wireVarint = 0
	wireBytes  = 2
)

// msgRecvStream is the part of drpc.Stream needed to receive a message with a
// chosen encoding. The generated download client embeds a drpc.Stream, so the
// streams this package gets implement it.
type msgRecvStream interface {
	MsgRecv(msg drpc.Message, enc drpc.Encoding) error
}

// reuseResponses returns a stream that decodes piece download responses into
// a message and a chunk buffer it reuses across receives, rather than letting
// the generated code allocate both for every chunk that arrives.
//
// It returns stream unchanged if the responses cannot be decoded that way.
func reuseResponses(stream downloadStream) downloadStream {
	recv, ok := stream.(msgRecvStream)
	if !ok {
		return stream
	}
	return &reusingDownloadStream{downloadStream: stream, recv: recv}
}

// reusingDownloadStream is a downloadStream whose Recv reuses the response it
// returns. The response, and the chunk data in it, are only valid until the
// next Recv. Download.Read consumes a chunk fully before receiving the next
// one, which is what makes this safe.
type reusingDownloadStream struct {
	downloadStream
	recv    msgRecvStream
	decoder chunkDecoder
	resp    pb.PieceDownloadResponse
}

// Recv receives the next response, overwriting the one returned before.
func (stream *reusingDownloadStream) Recv() (*pb.PieceDownloadResponse, error) {
	stream.resp = pb.PieceDownloadResponse{}
	if err := stream.recv.MsgRecv(&stream.resp, &stream.decoder); err != nil {
		return nil, err
	}
	return &stream.resp, nil
}

// chunkDecoder is a drpc.Encoding for piece download responses.
//
// Downloads consist almost entirely of responses carrying nothing but a
// chunk, and the generated code copies the chunk data into a fresh slice
// every time. Those allocations are the largest source of garbage in a
// download, so decode the chunk with picobuf into a buffer that is reused
// instead. Anything else,
// notably the piece hash and order limit of a repair download, falls back to
// the generated decoding.
type chunkDecoder struct {
	data  []byte
	chunk pb.PieceDownloadResponse_Chunk
}

// Marshal implements drpc.Encoding.
func (dec *chunkDecoder) Marshal(msg drpc.Message) ([]byte, error) {
	message, ok := msg.(picobuf.Message)
	if !ok {
		return nil, Error.New("unable to marshal %T", msg)
	}
	return picobuf.Marshal(message)
}

// Unmarshal implements drpc.Encoding.
func (dec *chunkDecoder) Unmarshal(buf []byte, msg drpc.Message) error {
	resp, ok := msg.(*pb.PieceDownloadResponse)
	if !ok {
		message, ok := msg.(picobuf.Message)
		if !ok {
			return Error.New("unable to unmarshal %T", msg)
		}
		return picobuf.Unmarshal(buf, message)
	}

	if dec.unmarshalChunk(buf, resp) {
		return nil
	}
	return picobuf.Unmarshal(buf, resp)
}

// unmarshalChunk decodes a response carrying only a chunk, and reports
// whether it did. Anything else, including a field this code does not know
// about or a field that does not parse, is left to the caller to decode.
func (dec *chunkDecoder) unmarshalChunk(buf []byte, resp *pb.PieceDownloadResponse) bool {
	var (
		offset            int64
		data              []byte
		haveChunk         bool
		haveData          bool
		restoredFromTrash bool
	)

	d := picobuf.NewDecoder(buf)
	d.Loop(func(d *picobuf.Decoder) {
		switch d.PendingField() {
		case responseChunkField:
			if haveChunk {
				// a message field sent twice merges, which is not worth
				// handling here.
				d.Fail(responseChunkField, "chunk sent more than once")
				return
			}
			if !matchWire(d, responseChunkField, wireBytes) {
				return
			}
			haveChunk = true
			d.Message(responseChunkField, func(d *picobuf.Decoder) {
				switch d.PendingField() {
				case chunkOffsetField:
					if matchWire(d, chunkOffsetField, wireVarint) {
						d.Int64(chunkOffsetField, &offset)
					}
				case chunkDataField:
					if !matchWire(d, chunkDataField, wireBytes) {
						return
					}
					haveData = true
					// this aliases the packet buffer, which the stream
					// reclaims as soon as Unmarshal returns, so the data is
					// copied out below.
					d.BytesView(chunkDataField, &data)
				default:
					rejectField(d)
				}
			})
		case responseRestoredFromTrashField:
			if matchWire(d, responseRestoredFromTrashField, wireVarint) {
				d.Bool(responseRestoredFromTrashField, &restoredFromTrash)
			}
		default:
			rejectField(d)
		}
	})
	if d.Err() != nil || !haveChunk {
		return false
	}

	dec.chunk = pb.PieceDownloadResponse_Chunk{Offset: offset}
	if haveData {
		if dec.data == nil {
			// an empty but present chunk decodes to an empty, non-nil slice,
			// the same as the generated decoding produces.
			dec.data = make([]byte, 0, len(data))
		}
		// the chunk is copied into a buffer this decoder owns and reuses.
		dec.data = append(dec.data[:0], data...)
		dec.chunk.Data = dec.data
	}

	resp.Chunk = &dec.chunk
	resp.RestoredFromTrash = restoredFromTrash
	return true
}

// matchWire reports whether the pending field is field with the given wire
// type, and stops decoding if it is field with another one. picobuf skips a
// field whose wire type does not match without an error, where the generated
// decoding keeps it as an unrecognized field, so the fast path must not
// accept it.
func matchWire(d *picobuf.Decoder, field picobuf.FieldNumber, wire int) bool {
	if d.MatchField(field, wire) {
		return true
	}
	d.Fail(field, "unexpected wire type")
	return false
}

// rejectField stops decoding at a field the fast path does not handle. The
// decoder also runs the callback once with no field pending, once a message
// has been decoded to its end, which is not a rejection.
func rejectField(d *picobuf.Decoder) {
	if field := d.PendingField(); field > 0 {
		d.Fail(field, "not a response carrying only a chunk")
	}
}
