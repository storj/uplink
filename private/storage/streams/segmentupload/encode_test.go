// Copyright (C) 2023 Storj Labs, Inc.
// See LICENSE for copying information.

package segmentupload

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
	"github.com/zeebo/errs"

	"storj.io/common/testrand"
	"storj.io/infectious"
)

func TestEncodedReader(t *testing.T) {
	rs := mustNewRedundancyStrategy(optimalShares, totalShares)

	t.Run("produces valid pieces", func(t *testing.T) {
		expected := bytes.Repeat([]byte{1}, rs.StripeSize())

		pieces := make([]infectious.Share, 0, rs.TotalCount())
		for i := 0; i < rs.TotalCount(); i++ {
			r := NewEncodedReader(bytes.NewReader(expected), rs, i)
			piece, err := io.ReadAll(r)
			require.NoError(t, err)
			pieces = append(pieces, infectious.Share{
				Number: i,
				Data:   piece,
			})
		}

		actual, err := rs.Decode(nil, pieces)
		require.NoError(t, err)

		require.Equal(t, expected, actual)
	})

	t.Run("batches match reading a stripe at a time", func(t *testing.T) {
		// 7 stripes, read in batches of 3, so the last batch is short.
		data := testrand.BytesInt(7 * rs.StripeSize())
		defer func(old int) { readBatchSize = old }(readBatchSize)

		for num := range rs.TotalCount() {
			readBatchSize = 1
			expected, err := io.ReadAll(NewEncodedReader(bytes.NewReader(data), rs, num))
			require.NoError(t, err)

			readBatchSize = 3 * rs.StripeSize()
			actual, err := io.ReadAll(NewEncodedReader(iotest.OneByteReader(bytes.NewReader(data)), rs, num))
			require.NoError(t, err)
			require.Equal(t, expected, actual)
		}

		// a partial stripe at the end is still an error when batching
		readBatchSize = 3 * rs.StripeSize()
		_, err := io.ReadAll(NewEncodedReader(bytes.NewReader(data[:len(data)-1]), rs, 0))
		require.EqualError(t, err, "unexpected EOF")
	})

	t.Run("data not padded correctly", func(t *testing.T) {
		shortData := bytes.Repeat([]byte{1}, rs.StripeSize()-1)
		r := NewEncodedReader(bytes.NewReader(shortData), rs, 0)
		_, err := io.ReadAll(r)
		require.EqualError(t, err, "unexpected EOF")
		// reading again should produce the same error
		_, err = io.ReadAll(r)
		require.EqualError(t, err, "unexpected EOF")
	})

	t.Run("read error at a stripe boundary", func(t *testing.T) {
		failed := errors.New("failed")
		for _, readErr := range []error{io.ErrUnexpectedEOF, errs.Wrap(io.ErrUnexpectedEOF), failed} {
			data := bytes.Repeat([]byte{1}, 2*rs.StripeSize())
			r := NewEncodedReader(&failingReader{data: data, err: readErr}, rs, 0)
			_, err := io.ReadAll(r)
			require.ErrorIs(t, err, readErr)
		}
	})

	t.Run("negative piece number", func(t *testing.T) {
		data := bytes.Repeat([]byte{1}, rs.StripeSize())
		r := NewEncodedReader(bytes.NewReader(data), rs, -1)
		_, err := io.ReadAll(r)
		require.EqualError(t, err, "num must be non-negative")
		// reading again should produce the same error
		_, err = io.ReadAll(r)
		require.EqualError(t, err, "num must be non-negative")
	})

	t.Run("out of range piece number", func(t *testing.T) {
		data := bytes.Repeat([]byte{1}, rs.StripeSize())
		r := NewEncodedReader(bytes.NewReader(data), rs, rs.TotalCount())
		_, err := io.ReadAll(r)
		require.EqualError(t, err, "num must be less than 4")
		// reading again should produce the same error
		_, err = io.ReadAll(r)
		require.EqualError(t, err, "num must be less than 4")
	})
}

// failingReader returns data and then err. It panics when it is read many
// times after failing, as a caller that mistakes err for the end of the data
// and keeps reading would.
type failingReader struct {
	data  []byte
	err   error
	fails int
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(r.data) > 0 {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	r.fails++
	if r.fails > 100 {
		panic("read again after failing")
	}
	return 0, r.err
}
