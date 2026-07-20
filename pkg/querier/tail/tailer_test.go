package tail

import (
	"context"
	"testing"
	"time"

	"github.com/grafana/loki/pkg/logproto"
	"github.com/stretchr/testify/require"
)

func TestTailer(t *testing.T) {
	tailer := NewTailer("1", "orgID", "query", 0, 10, time.Now())
	defer tailer.Close()

	tailer.Push(logproto.Stream{
		Labels: "{foo=\"bar\"}",
		Entries: []logproto.Entry{
			{Timestamp: time.Now(), Line: "line1"},
		},
	})

	stream, ok := tailer.Pop()
	require.True(t, ok)
	require.Equal(t, "{foo=\"bar\"}", stream.Labels)
	require.Len(t, stream.Entries, 1)
	require.Equal(t, "line1", stream.Entries[0].Line)
}

func TestTailer_Push_ContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	tailer := &Tailer{
		ctx:    ctx,
		cancel: cancel,
		queue:  make(chan logproto.Stream, 10),
	}
	tailer.Close() // Cancel the context

	done := make(chan struct{})
	go func() {
		for i := 0; i < 20; i++ {
			tailer.Push(logproto.Stream{})
		}
		close(done)
	}()

	select {
	case <-done:
		// Success
	case <-time.After(1 * time.Second):
		t.Fatal("Push blocked after context cancellation")
	}
}
