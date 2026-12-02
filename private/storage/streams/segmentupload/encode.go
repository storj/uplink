// Copyright (C) 2023 Storj Labs, Inc.
// See LICENSE for copying information.

package segmentupload

import (
	"bytes"
	"errors"
	"io"

	"github.com/zeebo/errs"

	"storj.io/common/encryption"
	"storj.io/uplink/private/eestream"
)

// readBatchSize is roughly how much an EncodedReader encodes from the segment
// at once. Taking a single stripe at a time makes every piece reader contend
// on the segment buffer for every few KiB.
var readBatchSize = 32 << 10

// viewReader is a reader that can hand out its next bytes without copying
// them. It is implemented by the segment buffer readers.
type viewReader interface {
	// ReadView consumes up to n of the next bytes, a multiple of unit, and
	// calls fn with them. It returns false without consuming anything when it
	// cannot do so, and the caller should use Read instead.
	ReadView(n, unit int, fn func([]byte) error) (ok bool, err error)
}

// EncodedReader provides a redundant piece for given reader.
type EncodedReader struct {
	stripes stripeSource
	rs      eestream.RedundancyStrategy
	num     int
	encode  func(stripes []byte) error // encodeShares, bound once
	shares  []byte                     // encoded shares, shares[pos:] are not returned yet
	pos     int
	err     error
}

// NewEncodedReader provides a reader that returns a redundant piece for the
// reader using the given redundancy strategy and piece number. The data in r
// must already be padded to a multiple of the stripe size.
func NewEncodedReader(r io.Reader, rs eestream.RedundancyStrategy, num int) *EncodedReader {
	return newEncodedReader(r, rs, num, false)
}

// NewPaddingEncodedReader is like NewEncodedReader, but r holds unpadded data
// and it is padded the same way as encryption.PadReader does.
//
// When r can hand out its bytes without copying, as the segment buffer readers
// can, stripes are encoded straight from r's memory, a batch at a time.
func NewPaddingEncodedReader(r io.Reader, rs eestream.RedundancyStrategy, num int) *EncodedReader {
	return newEncodedReader(r, rs, num, true)
}

func newEncodedReader(r io.Reader, rs eestream.RedundancyStrategy, num int, pad bool) *EncodedReader {
	stripeSize := rs.StripeSize()
	stripes := max(1, readBatchSize/stripeSize)
	batchSize := stripes * stripeSize

	// with views, copying is only the fallback, so a stripe at a time will do.
	view, _ := r.(viewReader)
	copySize := batchSize
	if view != nil {
		copySize = stripeSize
	}

	er := &EncodedReader{
		stripes: stripeSource{
			r:          r,
			view:       view,
			pad:        pad,
			stripeSize: stripeSize,
			batchSize:  batchSize,
			buf:        make([]byte, copySize),
		},
		rs:     rs,
		num:    num,
		shares: make([]byte, 0, stripes*rs.ErasureShareSize()),
	}
	er.encode = er.encodeShares
	return er
}

// Read reads the redundant piece data.
func (er *EncodedReader) Read(p []byte) (n int, err error) {
	// No need to trace this function because it's very fast and called many times.
	if er.err != nil {
		return 0, er.err
	}

	for len(p) > 0 {
		if er.pos == len(er.shares) {
			if err := er.stripes.next(er.encode); err != nil {
				er.err = err
				if errors.Is(err, io.EOF) {
					break
				}
				return 0, err
			}
		}

		nc := copy(p, er.shares[er.pos:])
		p = p[nc:]
		n += nc
		er.pos += nc
	}

	return n, er.err
}

// encodeShares encodes the num-th erasure share of each of the stripes into
// shares.
func (er *EncodedReader) encodeShares(stripes []byte) error {
	stripeSize, shareSize := er.stripes.stripeSize, er.rs.ErasureShareSize()
	count := len(stripes) / stripeSize
	er.shares, er.pos = er.shares[:count*shareSize], 0
	for i := range count {
		stripe := stripes[i*stripeSize : (i+1)*stripeSize]
		share := er.shares[i*shareSize : (i+1)*shareSize]
		if err := er.rs.EncodeSingle(stripe, share, er.num); err != nil {
			return err
		}
	}
	return nil
}

// stripeSource reads the data of a segment as whole stripes.
type stripeSource struct {
	r          io.Reader
	view       viewReader // set when r can hand out its bytes without copying
	pad        bool       // whether the end of the data still has to be padded
	stripeSize int
	batchSize  int    // the most a view hands out at once
	buf        []byte // stripes copied from r
}

// next calls fn with the next whole stripes: up to batchSize of them straight
// from the view, otherwise copied from r, as many as fit in buf. When padding,
// the leftover at the end of the data is padded and read after the stripes
// before it. It returns io.EOF when the stripes have run out.
func (s *stripeSource) next(fn func(stripes []byte) error) error {
	if s.view != nil {
		ok, err := s.view.ReadView(s.batchSize, s.stripeSize, fn)
		if ok || err != nil {
			return errs.Wrap(err)
		}
	}

	n, err := readFull(s.r, s.buf)
	switch {
	case err != nil && !errors.Is(err, io.EOF):
		return errs.Wrap(err)
	case n == len(s.buf):
		return fn(s.buf)
	case s.pad:
		// everything before the leftover was whole stripes, so padding the
		// leftover alone pads the same as padding all of the data.
		whole := n - n%s.stripeSize
		leftover := bytes.Clone(s.buf[whole:n])
		s.r = encryption.PadReader(io.NopCloser(bytes.NewReader(leftover)), s.stripeSize)
		s.view, s.pad = nil, false
		if whole == 0 {
			return s.next(fn)
		}
		return fn(s.buf[:whole])
	case n == 0:
		return io.EOF
	case n%s.stripeSize != 0:
		return errs.Wrap(io.ErrUnexpectedEOF)
	default:
		// the last stripes are fewer, but whole
		return fn(s.buf[:n])
	}
}

// readFull reads from r until buf is full or r ends. Unlike io.ReadFull, it
// reports the end of r as io.EOF even after a partial read, so an
// io.ErrUnexpectedEOF from r itself is not mistaken for the end.
func readFull(r io.Reader, buf []byte) (n int, err error) {
	for n < len(buf) && err == nil {
		var nn int
		nn, err = r.Read(buf[n:])
		n += nn
	}
	return n, err
}
