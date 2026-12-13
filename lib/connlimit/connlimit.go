// Package connlimit caps the streams open to storage, per file and per
// account.
//
// When a file has as many streams as it may, opening another closes the
// stream of that file read least recently once it has not been read for
// a while: players and browsers open the next stream before they drop
// the last. Until then the opening waits, so that streams still being
// read are not closed for one another, as readers of two places of a
// file would close each other's streams again and again. When an
// account has as
// many streams as it may, opening another waits for a slot. A stream
// closed while it still opens has its opening canceled, and keeps its
// account's slot until the opening returns, so that streams opening
// never outnumber the account's slots.
package connlimit

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// ErrPreempted is returned by the reads of a stream closed to make room
// for a newer stream of its file.
var ErrPreempted = errors.New("stream closed for a newer stream of the file")

// idlePreempt is how long a stream of a file has not been read before a
// newer stream of the file may close it.
const idlePreempt = 2 * time.Second

// Limiter caps open streams. A zero limit means no limit.
type Limiter struct {
	perFile    int
	perAccount int

	mu       sync.Mutex
	files    map[string]map[*Stream]struct{}
	accounts map[string]chan struct{}
	// freed is closed, and replaced, when a stream frees its file's slot.
	freed chan struct{}
}

// New makes a limiter allowing perFile streams of a file and perAccount
// streams of an account.
func New(perFile, perAccount int) *Limiter {
	return &Limiter{
		perFile:    perFile,
		perAccount: perAccount,
		files:      make(map[string]map[*Stream]struct{}),
		accounts:   make(map[string]chan struct{}),
		freed:      make(chan struct{}),
	}
}

// Stream is an open stream holding its slots until it is closed.
type Stream struct {
	l        *Limiter
	file     string
	perFile  int
	account  chan struct{}
	lastRead atomic.Int64
	once     sync.Once
	fileOnce sync.Once
	preempt  atomic.Bool
	// cancel ends the opening of the stream.
	cancel context.CancelFunc

	mu     sync.Mutex
	body   io.ReadCloser
	closed bool
}

// Open takes a slot for file and for account, then calls open with a
// context that ends with ctx or when the stream is closed while it
// opens. The slots are freed when the returned stream is closed or open
// fails.
func (l *Limiter) Open(ctx context.Context, file, account string, open func(context.Context) (io.ReadCloser, error)) (io.ReadCloser, error) {
	if l == nil {
		return open(ctx)
	}
	return l.OpenLimited(ctx, file, account, l.perFile, l.perAccount, open)
}

// OpenLimited is Open with the limits of file and account given: those
// of the storage serving them. The limits of an account are those of
// its first stream.
func (l *Limiter) OpenLimited(ctx context.Context, file, account string, perFile, perAccount int, open func(context.Context) (io.ReadCloser, error)) (io.ReadCloser, error) {
	if l == nil || (perFile <= 0 && perAccount <= 0) {
		return open(ctx)
	}
	// The opened body reads under ctx, so ctx ends only when the
	// stream closes or fails to open
	ctx, cancel := context.WithCancel(ctx)
	s := &Stream{l: l, file: file, perFile: perFile, cancel: cancel}
	s.lastRead.Store(time.Now().UnixNano())

	if perFile > 0 {
		if err := l.takeFileSlot(ctx, s); err != nil {
			cancel()
			return nil, err
		}
		// A stream that waited counts as read when it gets its slot
		s.lastRead.Store(time.Now().UnixNano())
	}

	if perAccount > 0 {
		l.mu.Lock()
		slots := l.accounts[account]
		if slots == nil {
			slots = make(chan struct{}, perAccount)
			l.accounts[account] = slots
		}
		l.mu.Unlock()
		select {
		case slots <- struct{}{}:
			s.account = slots
		case <-ctx.Done():
			s.release()
			cancel()
			return nil, ctx.Err()
		}
	}

	body, err := open(ctx)
	if err != nil {
		s.release()
		cancel()
		if s.preempt.Load() {
			return nil, ErrPreempted
		}
		return nil, err
	}
	s.mu.Lock()
	if s.closed {
		// Preempted while opening
		s.mu.Unlock()
		_ = body.Close()
		s.release()
		cancel()
		return nil, ErrPreempted
	}
	s.body = body
	s.mu.Unlock()
	return s, nil
}

// takeFileSlot adds s to the streams of its file once it has room: when
// the file has as many streams as it may, the stream read least recently
// is closed once it has not been read for idlePreempt, unless a stream
// closes first.
func (l *Limiter) takeFileSlot(ctx context.Context, s *Stream) error {
	for {
		l.mu.Lock()
		streams := l.files[s.file]
		if streams == nil {
			streams = make(map[*Stream]struct{})
			l.files[s.file] = streams
		}
		if len(streams) < s.perFile {
			streams[s] = struct{}{}
			l.mu.Unlock()
			return nil
		}
		victim := oldest(streams)
		idle := time.Since(time.Unix(0, victim.lastRead.Load()))
		if idle >= idlePreempt {
			delete(streams, victim)
			streams[s] = struct{}{}
			l.mu.Unlock()
			_ = victim.close(true)
			return nil
		}
		freed := l.freed
		l.mu.Unlock()
		timer := time.NewTimer(idlePreempt - idle)
		select {
		case <-freed:
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
		timer.Stop()
	}
}

// oldest returns the stream read least recently.
func oldest(streams map[*Stream]struct{}) *Stream {
	var out *Stream
	for s := range streams {
		if out == nil || s.lastRead.Load() < out.lastRead.Load() {
			out = s
		}
	}
	return out
}

// Read reads from the stream.
func (s *Stream) Read(p []byte) (int, error) {
	if s.preempt.Load() {
		return 0, ErrPreempted
	}
	s.lastRead.Store(time.Now().UnixNano())
	n, err := s.body.Read(p)
	if err != nil && s.preempt.Load() {
		err = ErrPreempted
	}
	return n, err
}

// Close closes the stream and frees its slots.
func (s *Stream) Close() error {
	return s.close(false)
}

// close frees the stream's slots and closes its body. A preempted
// stream's reads fail from then on. A stream still opening has its
// opening canceled and frees its account's slot once the opening
// returns.
func (s *Stream) close(preempted bool) error {
	if preempted {
		s.preempt.Store(true)
	}
	s.mu.Lock()
	body, closed := s.body, s.closed
	s.closed = true
	s.mu.Unlock()
	if body == nil {
		// Still opening: OpenLimited frees the slots when open returns.
		s.releaseFile()
		if s.cancel != nil {
			s.cancel()
		}
		return nil
	}
	s.release()
	if closed {
		return nil
	}
	err := body.Close()
	s.cancel()
	return err
}

// release frees the stream's slots.
func (s *Stream) release() {
	s.once.Do(func() {
		s.releaseFile()
		if s.account != nil {
			<-s.account
		}
	})
}

// releaseFile frees the stream's slot of its file.
func (s *Stream) releaseFile() {
	s.fileOnce.Do(func() {
		if s.perFile <= 0 {
			return
		}
		l := s.l
		l.mu.Lock()
		if streams := l.files[s.file]; streams != nil {
			if _, ok := streams[s]; ok {
				delete(streams, s)
				if len(streams) == 0 {
					delete(l.files, s.file)
				}
			}
		}
		if l.freed != nil {
			close(l.freed)
			l.freed = make(chan struct{})
		}
		l.mu.Unlock()
	})
}

// Streams returns the number of open streams of file.
func (l *Limiter) Streams(file string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.files[file])
}
