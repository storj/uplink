// Copyright (C) 2023 Storj Labs, Inc.
// See LICENSE for copying information.

package segmentupload

import (
	"errors"
	"io"

	"github.com/zeebo/errs"

	"storj.io/uplink/private/eestream"
)

// readBatchSize is roughly how much an EncodedReader reads from the segment
// at once. Reading a single stripe at a time makes every piece reader contend
// on the segment buffer for every few KiB.
var readBatchSize = 32 << 10

// EncodedReader provides a redundant piece for given reader.
type EncodedReader struct {
	r          io.Reader
	rs         eestream.RedundancyStrategy
	num        int
	stripeSize int
	stripes    []byte // whole stripes read from r
	shares     []byte // encoded shares, shares[pos:] are not returned yet
	pos        int
	err        error
}

// NewEncodedReader provides a reader that returns a redundant piece for the
// reader using the given redundancy strategy and piece number.
func NewEncodedReader(r io.Reader, rs eestream.RedundancyStrategy, num int) *EncodedReader {
	stripeSize := rs.StripeSize()
	stripes := max(1, readBatchSize/stripeSize)
	return &EncodedReader{
		r:          r,
		rs:         rs,
		num:        num,
		stripeSize: stripeSize,
		stripes:    make([]byte, stripes*stripeSize),
		shares:     make([]byte, 0, stripes*rs.ErasureShareSize()),
	}
}

// Read reads the redundant piece data.
func (er *EncodedReader) Read(p []byte) (n int, err error) {
	// No need to trace this function because it's very fast and called many times.
	if er.err != nil {
		return 0, er.err
	}

	for len(p) > 0 {
		if er.pos == len(er.shares) {
			if err := er.nextStripes(); err != nil {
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

// nextStripes reads the next whole stripes from r and encodes their num-th
// erasure shares into shares. It returns io.EOF when there are no more
// stripes.
func (er *EncodedReader) nextStripes() error {
	n, err := readFull(er.r, er.stripes)
	switch {
	case err == nil:
	case !errors.Is(err, io.EOF):
		return errs.Wrap(err)
	case n == 0:
		return io.EOF
	case n%er.stripeSize != 0:
		return errs.Wrap(io.ErrUnexpectedEOF)
	}
	// the last stripes may be fewer, but they are whole
	return er.encodeShares(er.stripes[:n])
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

// encodeShares encodes the num-th erasure share of each of the stripes into
// shares.
func (er *EncodedReader) encodeShares(stripes []byte) error {
	shareSize := er.rs.ErasureShareSize()
	count := len(stripes) / er.stripeSize
	er.shares, er.pos = er.shares[:count*shareSize], 0
	for i := range count {
		stripe := stripes[i*er.stripeSize : (i+1)*er.stripeSize]
		share := er.shares[i*shareSize : (i+1)*shareSize]
		if err := er.rs.EncodeSingle(stripe, share, er.num); err != nil {
			return err
		}
	}
	return nil
}
