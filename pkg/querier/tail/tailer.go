package tail

import (
	"context"
	"time"

	"github.com/grafana/loki/pkg/logproto"
)

// Tailer represents a tailing connection.
type Tailer struct {
	id     string
	orgID  string
	query  string
	delay  time.Duration
	limit  uint32
	start  time.Time
	ctx    context.Context
	cancel context.CancelFunc
	queue  chan logproto.Stream
}

// NewTailer creates a new Tailer.
func NewTailer(id, orgID, query string, delay time.Duration, limit uint32, start time.Time) *Tailer {
	ctx, cancel := context.WithCancel(context.Background())
	return &Tailer{
		id:     id,
		orgID:  orgID,
		query:  query,
		delay:  delay,
		limit:  limit,
		start:  start,
		ctx:    ctx,
		cancel: cancel,
		queue:  make(chan logproto.Stream, 100),
	}
}

// ID returns the tailer ID.
func (t *Tailer) ID() string {
	return t.id
}

// Push pushes a stream to the tailer.
func (t *Tailer) Push(stream logproto.Stream) {
	select {
	case t.queue <- stream:
	case <-t.ctx.Done():
	}
}

// Pop pops a stream from the tailer.
func (t *Tailer) Pop() (logproto.Stream, bool) {
	select {
	case <-t.ctx.Done():
		return logproto.Stream{}, false
	case stream, ok := <-t.queue:
		if !ok {
			return logproto.Stream{}, false
		}
		return stream, true
	}
}

// Close closes the tailer.
func (t *Tailer) Close() {
		t.cancel()
}
