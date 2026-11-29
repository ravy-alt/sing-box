package session

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/logger"
)

type closingDialConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *closingDialConn) Close() error { c.closed.Store(true); return nil }
func TestClientCloseRejectsLateDial(t *testing.T) {
	entered, resume := make(chan struct{}), make(chan struct{})
	conn := new(closingDialConn)
	client := NewClient(context.Background(), logger.NOP(), func(context.Context) (net.Conn, error) { close(entered); <-resume; return conn, nil }, nil, time.Hour, time.Hour, 0)
	done := make(chan error, 1)
	go func() { _, err := client.createSession(context.Background()); done <- err }()
	<-entered
	client.Close()
	close(resume)
	if err := <-done; !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("late dial: %v", err)
	}
	if !conn.closed.Load() {
		t.Fatal("late connection leaked")
	}
	client.sessionsLock.Lock()
	defer client.sessionsLock.Unlock()
	if len(client.sessions) != 0 {
		t.Fatal("late session registered in closed client")
	}
}
