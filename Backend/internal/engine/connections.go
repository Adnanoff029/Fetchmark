package engine

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"
)

// A slot belongs to a connection from the start of its dial until it closes.
// This includes connections kept alive for reuse by the shared transport.
type limitedDialer struct {
	slots     chan struct{}
	transport *http.Transport
	dial      func(context.Context, string, string) (net.Conn, error)
}

func (d *limitedDialer) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if err := d.acquire(ctx); err != nil {
		return nil, err
	}
	conn, err := d.dial(ctx, network, address)
	if err != nil {
		<-d.slots
		return nil, err
	}
	return &limitedConn{Conn: conn, slots: d.slots}, nil
}

func (d *limitedDialer) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case d.slots <- struct{}{}:
		return nil
	default:
	}

	// A different host can hold the last slot in its idle pool. Recheck only
	// while blocked because HTTP/2 streams can become idle after the first sweep.
	d.transport.CloseIdleConnections()
	recheck := time.NewTicker(250 * time.Millisecond)
	defer recheck.Stop()
	for {
		select {
		case d.slots <- struct{}{}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-recheck.C:
			d.transport.CloseIdleConnections()
		}
	}
}

type limitedConn struct {
	net.Conn
	slots chan struct{}
	once  sync.Once
	err   error
}

func (c *limitedConn) Close() error {
	c.once.Do(func() {
		c.err = c.Conn.Close()
		<-c.slots
	})
	return c.err
}
