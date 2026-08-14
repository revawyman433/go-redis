package pool

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

type closeTrackingConn struct {
	net.Conn
	onClose func()
}

func (c *closeTrackingConn) Close() error {
	c.onClose()
	return c.Conn.Close()
}

func TestConnPoolLeak(t *testing.T) {
	var closedCount int32

	dialer := func(ctx context.Context) (net.Conn, error) {
		// Simulate a slow dial
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
		}

		client, server := net.Pipe()
		
		wrappedConn := &closeTrackingConn{
			Conn: client,
			onClose: func() {
				atomic.AddInt32(&closedCount, 1)
			},
		}
		
		go func() {
			buf := make([]byte, 1024)
			for {
				_, err := server.Read(buf)
				if err != nil {
					_ = server.Close()
					break
				}
			}
		}()

		return wrappedConn, nil
	}

	connPool := NewConnPool(&Options{
		Dialer:   dialer,
		PoolSize: 2,
	})
	defer connPool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_, err := connPool.Get(ctx)
	if err != context.DeadlineExceeded {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}

	// Wait for the dialer to complete and connection to be closed
	deadline := time.Now().Add(200 * time.Millisecond)
	for {
		if atomic.LoadInt32(&closedCount) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for connection to be closed")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if connPool.Len() != 0 {
		t.Fatalf("expected pool length to be 0, got %d", connPool.Len())
	}
}
