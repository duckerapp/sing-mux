package http2

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitGoroutinesBelow(t *testing.T, max int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		runtime.GC()
		if n := runtime.NumGoroutine(); n <= max {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak: got %d, want <= %d", runtime.NumGoroutine(), max)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

// dropPingServer completes an HTTP/2 client handshake and swallows all incoming frames
// without replying to PINGs, keeping the TCP connection open until closed.
func startDropPingServer(t *testing.T) (net.Conn, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var serverMu sync.Mutex
	var serverConns []net.Conn
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			serverMu.Lock()
			serverConns = append(serverConns, c)
			serverMu.Unlock()
			wg.Add(1)
			go func(conn net.Conn) {
				defer wg.Done()
				defer conn.Close()
				preface := make([]byte, len(ClientPreface))
				if _, err := io.ReadFull(conn, preface); err != nil {
					return
				}
				fr := NewFramer(conn, conn)
				_ = fr.WriteSettings()
				for {
					if _, err := fr.ReadFrame(); err != nil {
						return
					}
				}
			}(c)
		}
	}()

	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		t.Fatal(err)
	}
	cleanup := func() {
		_ = clientConn.Close()
		_ = ln.Close()
		serverMu.Lock()
		for _, c := range serverConns {
			_ = c.Close()
		}
		serverMu.Unlock()
		wg.Wait()
	}
	return clientConn, cleanup
}

// TestPingCleanupOnContextCancel verifies that canceling Ping(ctx) deletes the entry
// from cc.pings and leaves no leaked goroutines once the connection closes.
func TestPingCleanupOnContextCancel(t *testing.T) {
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	rawConn, cleanup := startDropPingServer(t)
	tr := &Transport{
		ReadIdleTimeout:  30 * time.Second,
		PingTimeout:      200 * time.Millisecond,
		WriteByteTimeout: 200 * time.Millisecond,
	}
	cc, err := tr.NewClientConn(rawConn)
	if err != nil {
		cleanup()
		t.Fatal(err)
	}

	for i := 0; i < 25; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
		err := cc.Ping(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			_ = cc.Close()
			cleanup()
			t.Fatalf("ping #%d: err = %v, want context.DeadlineExceeded", i, err)
		}
	}

	cc.mu.Lock()
	leakedPings := len(cc.pings)
	cc.mu.Unlock()
	if leakedPings != 0 {
		_ = cc.Close()
		cleanup()
		t.Fatalf("cc.pings leaked %d entries after canceled pings", leakedPings)
	}

	_ = cc.Close()
	<-cc.readerDone
	cleanup()

	waitGoroutinesBelow(t, baseGoroutines, 2*time.Second)
}

// blockWriteConn blocks Write once armed until its write deadline expires or Close is called.
type blockWriteConn struct {
	net.Conn
	blockWrites atomic.Bool
	writeBegan  chan struct{}
	beganOnce   sync.Once

	mu            sync.Mutex
	writeDeadline time.Time
	deadlineCh    chan struct{}
	closed        chan struct{}
	closeOnce     sync.Once
}

func newBlockWriteConn(c net.Conn) *blockWriteConn {
	return &blockWriteConn{
		Conn:       c,
		writeBegan: make(chan struct{}),
		deadlineCh: make(chan struct{}),
		closed:     make(chan struct{}),
	}
}

func (c *blockWriteConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	close(c.deadlineCh)
	c.deadlineCh = make(chan struct{})
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *blockWriteConn) Write(p []byte) (int, error) {
	if !c.blockWrites.Load() {
		return c.Conn.Write(p)
	}
	c.beganOnce.Do(func() { close(c.writeBegan) })
	for {
		c.mu.Lock()
		dl := c.writeDeadline
		ch := c.deadlineCh
		c.mu.Unlock()

		var timerC <-chan time.Time
		var timer *time.Timer
		if !dl.IsZero() {
			wait := time.Until(dl)
			if wait <= 0 {
				return 0, os.ErrDeadlineExceeded
			}
			timer = time.NewTimer(wait)
			timerC = timer.C
		}
		select {
		case <-c.closed:
			if timer != nil {
				timer.Stop()
			}
			return 0, net.ErrClosed
		case <-timerC:
			return 0, os.ErrDeadlineExceeded
		case <-ch:
			if timer != nil {
				timer.Stop()
			}
		}
	}
}

func (c *blockWriteConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// TestWriteByteTimeoutUnblocksWMUAndStateNeverBlocks verifies:
// 1. State() does not block behind a stalled network write holding cc.wmu.
// 2. Canceled Ping(ctx) while wmu is stuck cleans up cc.pings and exits once wmu unlocks.
// 3. WriteByteTimeout aborts the stalled write and closes the dead connection cleanly.
func TestWriteByteTimeoutUnblocksWMUAndStateNeverBlocks(t *testing.T) {
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	rawConn, cleanup := startDropPingServer(t)
	bwConn := newBlockWriteConn(rawConn)
	tr := &Transport{
		ReadIdleTimeout:  30 * time.Second,
		PingTimeout:      150 * time.Millisecond,
		WriteByteTimeout: 180 * time.Millisecond,
	}
	cc, err := tr.NewClientConn(bwConn)
	if err != nil {
		cleanup()
		t.Fatal(err)
	}

	// Wait for initial server SETTINGS so we know handshake finished before blocking writes.
	select {
	case <-cc.seenSettingsChan:
	case <-time.After(2 * time.Second):
		_ = cc.Close()
		cleanup()
		t.Fatal("timed out waiting for server SETTINGS")
	}

	bwConn.blockWrites.Store(true)

	pr, pw := io.Pipe()
	req := &http.Request{
		Method: http.MethodConnect,
		Body:   pr,
		Header: make(http.Header),
		URL:    &url.URL{Scheme: "https", Host: "localhost"},
	}
	rtErrCh := make(chan error, 1)
	go func() {
		_, err := cc.RoundTrip(req)
		rtErrCh <- err
	}()

	// Wait until RoundTrip's writeHeaders actually enters blocked Write holding cc.wmu.
	select {
	case <-bwConn.writeBegan:
	case <-time.After(2 * time.Second):
		_ = pw.Close()
		_ = cc.Close()
		cleanup()
		t.Fatal("blocked write never started")
	}

	// State() MUST NOT block on cc.wmu while Write is stalled!
	stateDone := make(chan ClientConnState, 1)
	go func() {
		stateDone <- cc.State()
	}()
	select {
	case <-stateDone:
	case <-time.After(50 * time.Millisecond):
		_ = pw.Close()
		_ = cc.Close()
		cleanup()
		t.Fatal("ClientConn.State() blocked behind cc.wmu")
	}

	// Ping canceled while cc.wmu is stuck must return promptly and clean cc.pings.
	pingCtx, pingCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	pingErr := cc.Ping(pingCtx)
	pingCancel()
	if !errors.Is(pingErr, context.DeadlineExceeded) {
		_ = pw.Close()
		_ = cc.Close()
		cleanup()
		t.Fatalf("ping err = %v, want context.DeadlineExceeded", pingErr)
	}
	cc.mu.Lock()
	leakedPings := len(cc.pings)
	cc.mu.Unlock()
	if leakedPings != 0 {
		_ = pw.Close()
		_ = cc.Close()
		cleanup()
		t.Fatalf("cc.pings leaked %d entries while wmu stuck", leakedPings)
	}

	// WriteByteTimeout (180 ms) must break the write stall and close the connection.
	select {
	case err := <-rtErrCh:
		if err == nil {
			_ = pw.Close()
			_ = cc.Close()
			cleanup()
			t.Fatal("RoundTrip unexpectedly succeeded on stalled write")
		}
	case <-time.After(2 * time.Second):
		_ = pw.Close()
		_ = cc.Close()
		cleanup()
		t.Fatal("WriteByteTimeout did not unblock stalled RoundTrip")
	}
	_ = pw.Close()

	select {
	case <-cc.readerDone:
	case <-time.After(2 * time.Second):
		_ = cc.Close()
		cleanup()
		t.Fatal("ClientConn did not close after WriteByteTimeout")
	}
	cleanup()

	waitGoroutinesBelow(t, baseGoroutines, 2*time.Second)
}

// TestReadLoopStopsIdleTimerOnClose ensures ReadIdleTimeout timer does not fire
// healthCheck after a ClientConn is closed.
func TestReadLoopStopsIdleTimerOnClose(t *testing.T) {
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	rawConn, cleanup := startDropPingServer(t)
	var lostPingCalls atomic.Int32
	tr := &Transport{
		ReadIdleTimeout:  80 * time.Millisecond,
		PingTimeout:      50 * time.Millisecond,
		WriteByteTimeout: 50 * time.Millisecond,
		CountError: func(errType string) {
			if errType == "conn_close_lost_ping" {
				lostPingCalls.Add(1)
			}
		},
	}
	cc, err := tr.NewClientConn(rawConn)
	if err != nil {
		cleanup()
		t.Fatal(err)
	}
	_ = cc.Close()
	<-cc.readerDone
	cleanup()

	time.Sleep(200 * time.Millisecond)
	if got := lostPingCalls.Load(); got != 0 {
		t.Fatalf("healthCheck fired %d times after ClientConn.Close()", got)
	}
	waitGoroutinesBelow(t, baseGoroutines, 2*time.Second)
}

// TestSetGoAwayClosesIdleConnImmediately ensures an idle ClientConn closes promptly
// when it receives GOAWAY even if the server keeps the TCP socket open.
func TestSetGoAwayClosesIdleConnImmediately(t *testing.T) {
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverDone := make(chan struct{})
	stopServer := make(chan struct{})
	go func() {
		defer close(serverDone)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		preface := make([]byte, len(ClientPreface))
		if _, err := io.ReadFull(conn, preface); err != nil {
			return
		}
		fr := NewFramer(conn, conn)
		_ = fr.WriteSettings()
		_ = fr.WriteGoAway(0, ErrCodeNo, nil)
		// Deliberately keep TCP connection open until test ends.
		<-stopServer
	}()

	rawConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		close(stopServer)
		_ = ln.Close()
		<-serverDone
		t.Fatal(err)
	}
	tr := &Transport{
		ReadIdleTimeout:  30 * time.Second,
		PingTimeout:      200 * time.Millisecond,
		WriteByteTimeout: 200 * time.Millisecond,
	}
	cc, err := tr.NewClientConn(rawConn)
	if err != nil {
		_ = rawConn.Close()
		close(stopServer)
		_ = ln.Close()
		<-serverDone
		t.Fatal(err)
	}

	select {
	case <-cc.readerDone:
	case <-time.After(time.Second):
		_ = cc.Close()
		close(stopServer)
		_ = ln.Close()
		<-serverDone
		t.Fatal("idle ClientConn did not close promptly after GOAWAY")
	}

	if st := cc.State(); !st.Closed {
		t.Fatalf("State().Closed = false after idle GOAWAY")
	}

	close(stopServer)
	_ = ln.Close()
	<-serverDone
	waitGoroutinesBelow(t, baseGoroutines, 2*time.Second)
}

// TestDirectClientConnRoundTripFailsFastOnUnusable confirms direct ClientConn.RoundTrip
// returns errClientConnUnusable immediately without entering Transport's retry backoff loop.
func TestDirectClientConnRoundTripFailsFastOnUnusable(t *testing.T) {
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	rawConn, cleanup := startDropPingServer(t)
	tr := &Transport{
		ReadIdleTimeout:  30 * time.Second,
		PingTimeout:      200 * time.Millisecond,
		WriteByteTimeout: 200 * time.Millisecond,
	}
	cc, err := tr.NewClientConn(rawConn)
	if err != nil {
		cleanup()
		t.Fatal(err)
	}
	cc.SetDoNotReuse()

	pr, pw := io.Pipe()
	defer pw.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := (&http.Request{
		Method: http.MethodConnect,
		Body:   pr,
		Header: make(http.Header),
		URL:    &url.URL{Scheme: "https", Host: "localhost"},
	}).WithContext(ctx)

	start := time.Now()
	_, err = cc.RoundTrip(req)
	elapsed := time.Since(start)
	if !errors.Is(err, errClientConnUnusable) {
		_ = cc.Close()
		cleanup()
		t.Fatalf("RoundTrip err = %v, want errClientConnUnusable", err)
	}
	if elapsed > 200*time.Millisecond {
		_ = cc.Close()
		cleanup()
		t.Fatalf("direct RoundTrip took %v, want <200ms", elapsed)
	}

	_ = cc.Close()
	<-cc.readerDone
	cleanup()
	waitGoroutinesBelow(t, baseGoroutines, 2*time.Second)
}
