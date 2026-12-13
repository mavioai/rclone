package connlimit

import (
	"context"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type body struct {
	io.Reader
	closed bool
}

func (b *body) Close() error {
	b.closed = true
	return nil
}

func opener(b *body) func(context.Context) (io.ReadCloser, error) {
	return func(context.Context) (io.ReadCloser, error) { return b, nil }
}

func newBody() *body {
	return &body{Reader: strings.NewReader("0123456789")}
}

func TestUnlimited(t *testing.T) {
	l := New(0, 0)
	b := newBody()
	rc, err := l.Open(context.Background(), "f", "a", opener(b))
	require.NoError(t, err)
	assert.Equal(t, b, rc)
}

func TestPreemptsLeastRecentlyRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		l := New(2, 0)
		b1, b2, b3 := newBody(), newBody(), newBody()
		s1, err := l.Open(ctx, "f", "a", opener(b1))
		require.NoError(t, err)
		time.Sleep(time.Second)
		s2, err := l.Open(ctx, "f", "a", opener(b2))
		require.NoError(t, err)
		time.Sleep(time.Second)
		// Reading s1 makes s2 the least recently read
		_, err = s1.Read(make([]byte, 1))
		require.NoError(t, err)
		time.Sleep(time.Second)

		s3, err := l.Open(ctx, "f", "a", opener(b3))
		require.NoError(t, err)
		assert.True(t, b2.closed)
		_, err = s2.Read(make([]byte, 1))
		assert.ErrorIs(t, err, ErrPreempted)
		assert.NoError(t, s2.Close())
		assert.Equal(t, 2, l.Streams("f"))

		// Another file has slots of its own
		s4, err := l.Open(ctx, "g", "a", opener(newBody()))
		require.NoError(t, err)
		assert.False(t, b1.closed)

		for _, s := range []io.Closer{s1, s3, s4} {
			require.NoError(t, s.Close())
		}
		assert.Equal(t, 0, l.Streams("f"))
	})
}

func TestAccountWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := New(0, 1)
		s1, err := l.Open(context.Background(), "f", "a", opener(newBody()))
		require.NoError(t, err)

		// Another account is not held up
		s2, err := l.Open(context.Background(), "g", "b", opener(newBody()))
		require.NoError(t, err)
		require.NoError(t, s2.Close())

		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, err = l.Open(ctx, "g", "a", opener(newBody()))
		assert.ErrorIs(t, err, context.DeadlineExceeded)

		opened := make(chan io.ReadCloser)
		go func() {
			s, err := l.Open(context.Background(), "g", "a", opener(newBody()))
			assert.NoError(t, err)
			opened <- s
		}()
		synctest.Wait()
		select {
		case <-opened:
			t.Fatal("opened while the account was full")
		default:
		}
		require.NoError(t, s1.Close())
		s3 := <-opened
		require.NoError(t, s3.Close())
	})
}

func TestFailedOpenFreesSlots(t *testing.T) {
	l := New(1, 1)
	_, err := l.Open(context.Background(), "f", "a", func(context.Context) (io.ReadCloser, error) { return nil, io.ErrUnexpectedEOF })
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Equal(t, 0, l.Streams("f"))
	s, err := l.Open(context.Background(), "f", "a", opener(newBody()))
	require.NoError(t, err)
	require.NoError(t, s.Close())
}

func TestOpenLimited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		l := New(0, 0)
		b1 := newBody()
		s1, err := l.OpenLimited(ctx, "f", "a", 1, 0, opener(b1))
		require.NoError(t, err)
		// Limits are given per open: the file's single slot is taken
		// over once its stream has not been read for a while
		s2, err := l.OpenLimited(ctx, "f", "a", 1, 0, opener(newBody()))
		require.NoError(t, err)
		assert.True(t, b1.closed)
		assert.Equal(t, 1, l.Streams("f"))
		// No limits, no slots
		s3, err := l.OpenLimited(ctx, "f", "a", 0, 0, opener(newBody()))
		require.NoError(t, err)
		assert.Equal(t, 1, l.Streams("f"))
		for _, s := range []io.Closer{s1, s2, s3} {
			require.NoError(t, s.Close())
		}
		assert.Equal(t, 0, l.Streams("f"))
	})
}

func TestPreemptWhileOpening(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A stream preempted while it opens has its opening canceled, and
		// keeps its account's slot until the opening returns.
		l := New(1, 1)
		ctx := context.Background()
		opening := make(chan struct{})
		release := make(chan struct{})
		first := make(chan error, 1)
		go func() {
			_, err := l.Open(ctx, "f", "a", func(ctx context.Context) (io.ReadCloser, error) {
				close(opening)
				<-ctx.Done()
				<-release
				return nil, ctx.Err()
			})
			first <- err
		}()
		<-opening
		second := make(chan io.ReadCloser, 1)
		go func() {
			s, err := l.Open(ctx, "f", "a", opener(newBody()))
			assert.NoError(t, err)
			second <- s
		}()
		select {
		case <-second:
			t.Fatal("opened while the account's slot was still held by a stream opening")
		case <-time.After(50 * time.Millisecond):
		}
		close(release)
		assert.ErrorIs(t, <-first, ErrPreempted)
		s := <-second
		require.NoError(t, s.Close())
		assert.Equal(t, 0, l.Streams("f"))
	})
}

// ctxBody reads like an HTTP body: under the context of its request.
type ctxBody struct {
	ctx context.Context
	io.Reader
}

func (b ctxBody) Read(p []byte) (int, error) {
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	return b.Reader.Read(p)
}

func (b ctxBody) Close() error { return nil }

// The body of an opened stream keeps reading after the open returns,
// and its context ends when the stream closes.
func TestOpenedBodyReads(t *testing.T) {
	l := New(0, 0)
	var openCtx context.Context
	rc, err := l.OpenLimited(context.Background(), "file", "account", 2, 4, func(ctx context.Context) (io.ReadCloser, error) {
		openCtx = ctx
		return ctxBody{ctx: ctx, Reader: strings.NewReader("content")}, nil
	})
	require.NoError(t, err)
	data, err := io.ReadAll(rc)
	require.NoError(t, err)
	assert.Equal(t, "content", string(data))
	require.NoError(t, openCtx.Err())
	require.NoError(t, rc.Close())
	assert.ErrorIs(t, openCtx.Err(), context.Canceled)
}

// A stream being read is not closed for a newer stream of its file: the
// newer one waits until a stream closes, or goes unread for idlePreempt.
func TestWaitsForStreamsRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		l := New(2, 0)
		long := func() *body { return &body{Reader: strings.NewReader(strings.Repeat("x", 100))} }
		b1, b2 := long(), long()
		s1, err := l.Open(ctx, "f", "a", opener(b1))
		require.NoError(t, err)
		s2, err := l.Open(ctx, "f", "a", opener(b2))
		require.NoError(t, err)

		opened := make(chan io.ReadCloser, 1)
		open := func() {
			s, err := l.Open(ctx, "f", "a", opener(newBody()))
			assert.NoError(t, err)
			opened <- s
		}
		go open()
		// Both streams are read more often than idlePreempt
		for range 5 {
			time.Sleep(idlePreempt / 2)
			_, err = s1.Read(make([]byte, 1))
			require.NoError(t, err)
			_, err = s2.Read(make([]byte, 1))
			require.NoError(t, err)
			synctest.Wait()
			select {
			case <-opened:
				t.Fatal("closed a stream being read")
			default:
			}
		}
		// A stream closing lets the newer one in at once
		time.Sleep(idlePreempt / 4)
		require.NoError(t, s1.Close())
		s3 := <-opened
		assert.False(t, b2.closed)

		// A stream left unread is closed for a newer one
		go open()
		time.Sleep(idlePreempt)
		s4 := <-opened
		assert.True(t, b2.closed)
		_, err = s2.Read(make([]byte, 1))
		assert.ErrorIs(t, err, ErrPreempted)

		// A context ending ends the wait
		for _, s := range []io.Reader{s3, s4} {
			_, err = s.Read(make([]byte, 1))
			require.NoError(t, err)
		}
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		_, err = l.Open(cctx, "f", "a", opener(newBody()))
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, 2, l.Streams("f"))

		for _, s := range []io.Closer{s2, s3, s4} {
			require.NoError(t, s.Close())
		}
		assert.Equal(t, 0, l.Streams("f"))
	})
}
