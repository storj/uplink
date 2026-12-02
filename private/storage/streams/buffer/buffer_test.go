// Copyright (C) 2023 Storj Labs, Inc.
// See LICENSE for copying information.

package buffer

import (
	"io"
	"testing"
	"testing/iotest"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

func TestBuffer(t *testing.T) {
	buf := New(NewMemoryBackend(25), 10)
	r1 := buf.Reader()
	r2 := buf.Reader()

	requireRead := func(r io.Reader, n int, err error) {
		t.Helper()
		m, gerr := r.Read(make([]byte, n))
		require.Equal(t, err, gerr)
		require.Equal(t, n, m)
	}

	requireWrite := func(w io.Writer, n int) {
		t.Helper()
		m, err := w.Write(make([]byte, n))
		require.NoError(t, err)
		require.Equal(t, n, m)
	}

	requireWrite(buf, 10)
	requireRead(r1, 5, nil)
	requireWrite(buf, 5)
	requireRead(r2, 15, nil)
	requireWrite(buf, 10)
	requireRead(r1, 20, nil)
	requireRead(r2, 10, nil)

	buf.DoneWriting(nil)

	requireRead(r1, 0, io.EOF)
	requireRead(r2, 0, io.EOF)

	buf.DoneReading(nil)
}

func TestBufferSimpleConcurrent(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		const amount = 10*1024 + 10
		testBufferSimpleConcurrent(t, NewMemoryBackend(amount), amount)
	})

	t.Run("chunked", func(t *testing.T) {
		const amount = chunkSize + 1
		testBufferSimpleConcurrent(t, NewChunkBackend(amount), amount)
	})
}

func testBufferSimpleConcurrent(t *testing.T, backend Backend, amount int64) {
	buf := New(backend, 2)
	defer buf.DoneReading(nil)

	r := buf.Reader()

	go func() {
		var tmp [1]byte
		for range amount {
			_, _ = buf.Write(tmp[:])
		}
		buf.DoneWriting(nil)
	}()

	var tmp [1]byte
	for {
		_, err := r.Read(tmp[:])
		if err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
	}
}

type eternalReader struct{}

func (eternalReader) Read(p []byte) (int, error) { return len(p), nil }

func TestWriteBufferConcurrent(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		const amount = 10*1024 + 10
		testWriteBufferConcurrent(t, NewMemoryBackend(amount), amount)
	})

	t.Run("chunked", func(t *testing.T) {
		const amount = 10*1024 + 10
		testWriteBufferConcurrent(t, NewChunkBackend(amount), amount)
	})
}

func testWriteBufferConcurrent(t *testing.T, backend Backend, amount int64) {
	type result struct {
		n   int64
		err error
	}
	wrap := func(n int64, err error) result { return result{n, err} }

	results := make(chan result)
	buf := New(backend, 1024)
	defer buf.DoneReading(nil)

	go func() {
		results <- wrap(io.CopyN(buf, eternalReader{}, amount))
		buf.DoneWriting(nil)
	}()

	go func() { results <- wrap(io.Copy(io.Discard, iotest.OneByteReader(buf.Reader()))) }()
	go func() { results <- wrap(io.Copy(io.Discard, iotest.HalfReader(buf.Reader()))) }()
	for range 10 {
		go func() { results <- wrap(io.Copy(io.Discard, buf.Reader())) }()
	}

	for range 13 {
		require.Equal(t, result{amount, nil}, <-results)
	}
}

// TestBufferReadViewBehind checks that a reader behind the others gets the
// bytes already written, instead of waiting for the writer to write n bytes.
func TestBufferReadViewBehind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := New(NewMemoryBackend(1000), 1000)
		ahead := buf.Reader().(*bufferReader)
		behind := buf.Reader().(*bufferReader)

		_, err := buf.Write(make([]byte, 250))
		require.NoError(t, err)

		// the reader ahead takes everything written, so the writer is not
		// held back by it.
		ok, err := ahead.ReadView(250, 10, func([]byte) error { return nil })
		require.NoError(t, err)
		require.True(t, ok)

		// the reader behind asks for more than was written. If it waited for
		// the writer, synctest would report the deadlock.
		var got int
		ok, err = behind.ReadView(500, 10, func(p []byte) error { got = len(p); return nil })
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, 250, got)

		buf.DoneWriting(nil)
		buf.DoneReading(nil)
	})
}

func TestBufferReadView(t *testing.T) {
	buf := New(NewChunkBackend(2*chunkSize), 2*chunkSize)
	r := buf.Reader().(*bufferReader)

	data := make([]byte, chunkSize+100)
	for i := range data {
		data[i] = byte(i * 7)
	}
	_, err := buf.Write(data[:chunkSize-10])
	require.NoError(t, err)

	var got []byte
	view := func(p []byte) error {
		got = append(got, p...)
		return nil
	}

	// a view of written bytes within one chunk
	ok, err := r.ReadView(chunkSize-20, 1, view)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, data[:chunkSize-20], got)

	// fewer than unit bytes written yet: nothing is consumed
	ok, err = r.ReadView(20, 20, view)
	require.NoError(t, err)
	require.False(t, ok)

	_, err = buf.Write(data[chunkSize-10:])
	require.NoError(t, err)

	// written, but split across two chunks: nothing is consumed
	ok, err = r.ReadView(30, 1, view)
	require.NoError(t, err)
	require.False(t, ok)

	// Read picks up where the view left off
	p := make([]byte, 30)
	n, err := r.Read(p)
	require.NoError(t, err)
	require.Equal(t, 30, n)
	got = append(got, p...)

	ok, err = r.ReadView(50, 10, view)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, data[:chunkSize+60], got)

	buf.DoneWriting(nil)

	// fewer bytes left than asked for: only whole units are consumed
	ok, err = r.ReadView(100, 15, view)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, data[:chunkSize+90], got)

	// less than a unit left: nothing is consumed
	ok, err = r.ReadView(15, 15, view)
	require.NoError(t, err)
	require.False(t, ok)

	// an error from fn is returned and the bytes count as consumed
	ok, err = r.ReadView(5, 5, func([]byte) error { return io.ErrShortBuffer })
	require.ErrorIs(t, err, io.ErrShortBuffer)
	require.True(t, ok)

	rest, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, data[chunkSize+95:], rest)

	buf.DoneReading(nil)

	// a closed backend
	ok, err = r.ReadView(1, 1, view)
	require.Error(t, err)
	require.False(t, ok)
}

func TestMemoryBackendViewAt(t *testing.T) {
	b := NewMemoryBackend(10)
	_, err := b.Write([]byte("abcdef"))
	require.NoError(t, err)

	var got string
	ok, err := b.ViewAt(2, 3, func(p []byte) error { got = string(p); return nil })
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "cde", got)

	ok, err = b.ViewAt(4, 3, func(p []byte) error { return nil })
	require.NoError(t, err)
	require.False(t, ok)

	require.NoError(t, b.Close())
	_, err = b.ViewAt(0, 1, func(p []byte) error { return nil })
	require.ErrorIs(t, err, io.ErrClosedPipe)
}
