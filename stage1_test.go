package mux

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/sing-mux/http2"
	"github.com/metacubex/sing/common/buf"
	"github.com/metacubex/sing/common/bufio"
	"github.com/metacubex/sing/common/logger"
	M "github.com/metacubex/sing/common/metadata"
	N "github.com/metacubex/sing/common/network"
)

func waitForGoroutines(t *testing.T, max int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		runtime.GC()
		if n := runtime.NumGoroutine(); n <= max {
			return
		}
		if time.Now().After(deadline) {
			stack := make([]byte, 64<<10)
			n := runtime.Stack(stack, true)
			t.Fatalf("goroutine leak: got %d, want <= %d\n%s", runtime.NumGoroutine(), max, stack[:n])
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func waitForZeroConns(t *testing.T, openConns *atomic.Int32, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if n := openConns.Load(); n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("socket leak: openConns = %d, want 0", openConns.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type trackedConn struct {
	net.Conn
	openConns *atomic.Int32
	closeOnce sync.Once
}

func (c *trackedConn) Close() error {
	c.closeOnce.Do(func() {
		c.openConns.Add(-1)
	})
	return c.Conn.Close()
}

type trackedServer struct {
	listener net.Listener
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    []net.Conn
}

func startTrackedEchoServer(t *testing.T) *trackedServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewService(ServiceOptions{
		NewStreamContext: func(ctx context.Context, conn net.Conn) context.Context { return ctx },
		Logger:           logger.NOP(),
		Handler:          echoHandler{},
	})
	if err != nil {
		_ = ln.Close()
		t.Fatal(err)
	}
	srv := &trackedServer{listener: ln}
	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			srv.mu.Lock()
			srv.conns = append(srv.conns, c)
			srv.mu.Unlock()
			srv.wg.Add(1)
			go func(conn net.Conn) {
				defer srv.wg.Done()
				defer conn.Close()
				_ = service.NewConnection(context.Background(), conn, M.Metadata{})
			}(c)
		}
	}()
	return srv
}

func (s *trackedServer) Close() {
	_ = s.listener.Close()
	s.mu.Lock()
	conns := append([]net.Conn(nil), s.conns...)
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
}

type trackedDialer struct {
	addr      string
	dials     atomic.Int32
	openConns atomic.Int32
	hook      func(ctx context.Context, attempt int32) (net.Conn, error)
}

func (d *trackedDialer) dialRaw(ctx context.Context) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", d.addr)
	if err != nil {
		return nil, err
	}
	d.openConns.Add(1)
	return &trackedConn{Conn: conn, openConns: &d.openConns}, nil
}

func (d *trackedDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	attempt := d.dials.Add(1)
	if d.hook != nil {
		return d.hook(ctx, attempt)
	}
	return d.dialRaw(ctx)
}

func (d *trackedDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, os.ErrInvalid
}

func echoRoundTrip(conn net.Conn, msg string) error {
	if _, err := conn.Write([]byte(msg)); err != nil {
		return err
	}
	reply := make([]byte, len(msg))
	_, err := io.ReadFull(conn, reply)
	if err != nil {
		return err
	}
	if string(reply) != msg {
		return errors.New("echo mismatch: " + string(reply))
	}
	return nil
}

// TestDirectRoundTripFailsFastOnDeadConn verifies that h2MuxClientSession.Open fails
// immediately on a closed ClientConn (no 5 s retry backoff loop and no spurious onStall).
func TestDirectRoundTripFailsFastOnDeadConn(t *testing.T) {
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	srv := startTrackedEchoServer(t)
	dialer := &trackedDialer{addr: srv.listener.Addr().String()}
	raw, err := dialer.dialRaw(context.Background())
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	protoConn := newProtocolConn(raw, Request{Version: Version0, Protocol: ProtocolH2Mux})
	session, err := newH2MuxClient(protoConn, 200*time.Millisecond, 200*time.Millisecond)
	if err != nil {
		_ = raw.Close()
		srv.Close()
		t.Fatal(err)
	}
	var stalled atomic.Int32
	session.onStall = func() { stalled.Add(1) }

	// Close the underlying connection directly so ClientConn becomes unusable.
	_ = session.Close()

	start := time.Now()
	stream, err := session.Open(5 * time.Second)
	elapsed := time.Since(start)
	if err == nil {
		_ = stream.Close()
		srv.Close()
		t.Fatal("Open on closed session unexpectedly succeeded")
	}
	if elapsed > 200*time.Millisecond {
		srv.Close()
		t.Fatalf("Open on dead session took %v, want fast failure (<200ms)", elapsed)
	}
	if got := stalled.Load(); got != 0 {
		srv.Close()
		t.Fatalf("onStall fired %d times on closed session, want 0", got)
	}

	// Also verify direct clientConn.RoundTrip fails fast when invoked on an already-closed ClientConn.
	raw2, err := dialer.dialRaw(context.Background())
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	protoConn2 := newProtocolConn(raw2, Request{Version: Version0, Protocol: ProtocolH2Mux})
	session2, err := newH2MuxClient(protoConn2, 200*time.Millisecond, 200*time.Millisecond)
	if err != nil {
		_ = raw2.Close()
		srv.Close()
		t.Fatal(err)
	}
	// Open one valid stream, then force-close the underlying transport without calling session2.Close()
	// to test direct ClientConn.RoundTrip failure speed.
	st1, err := session2.Open(2 * time.Second)
	if err != nil {
		_ = session2.Close()
		srv.Close()
		t.Fatal(err)
	}
	_ = st1.Close()
	_ = session2.clientConn.Close()

	start = time.Now()
	if _, err := session2.Open(5 * time.Second); err == nil {
		srv.Close()
		t.Fatal("Open after clientConn.Close() unexpectedly succeeded")
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		srv.Close()
		t.Fatalf("Open after clientConn.Close() took %v, want <200ms", elapsed)
	}
	_ = session2.Close()

	// Verify mid-Open connection drop fails Read promptly without waiting for tcpTimeout or firing onStall.
	raw3, err := dialer.dialRaw(context.Background())
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	protoConn3 := newProtocolConn(raw3, Request{Version: Version0, Protocol: ProtocolH2Mux})
	session3, err := newH2MuxClient(protoConn3, 200*time.Millisecond, 200*time.Millisecond)
	if err != nil {
		_ = raw3.Close()
		srv.Close()
		t.Fatal(err)
	}
	var stalled3 atomic.Int32
	session3.onStall = func() { stalled3.Add(1) }
	st3, err := session3.Open(5 * time.Second)
	if err != nil {
		_ = session3.Close()
		srv.Close()
		t.Fatal(err)
	}
	_ = raw3.Close()
	start = time.Now()
	_, readErr := st3.Read(make([]byte, 8))
	_ = st3.Close()
	if readErr == nil {
		_ = session3.Close()
		srv.Close()
		t.Fatal("Read on dropped stream unexpectedly succeeded")
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		_ = session3.Close()
		srv.Close()
		t.Fatalf("Read on dropped stream took %v, want <200ms", elapsed)
	}
	if got := stalled3.Load(); got != 0 {
		_ = session3.Close()
		srv.Close()
		t.Fatalf("onStall fired %d times on closed conn, want 0", got)
	}
	_ = session3.Close()

	srv.Close()
	waitForZeroConns(t, &dialer.openConns, 2*time.Second)
	waitForGoroutines(t, baseGoroutines, 2*time.Second)
}

// goAwayTriggerServer serves sing-mux over HTTP/2 and sends a graceful GOAWAY
// (via Connection: close on the HTTP/2 response) when a stream requests destination "goaway.test:80".
type goAwayTriggerServer struct {
	listener net.Listener
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    []net.Conn
}

func startGoAwayTriggerServer(t *testing.T) *goAwayTriggerServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &goAwayTriggerServer{listener: ln}
	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			srv.mu.Lock()
			srv.conns = append(srv.conns, c)
			srv.mu.Unlock()
			srv.wg.Add(1)
			go func(conn net.Conn) {
				defer srv.wg.Done()
				defer conn.Close()
				req, err := ReadRequest(conn)
				if err != nil || req.Protocol != ProtocolH2Mux {
					return
				}
				var streamSeq atomic.Int32
				h2s := &http2.Server{
					IdleTimeout:      30 * time.Second,
					MaxReadFrameSize: buf.BufferSize,
				}
				h2s.ServeConn(conn, &http2.ServeConnOpts{
					Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						seq := streamSeq.Add(1)
						// On the 2nd stream of a connection, trigger graceful GOAWAY while
						// stream 1 remains active on the same HTTP/2 connection.
						if seq == 2 {
							w.Header().Set("Connection", "close")
						}
						w.WriteHeader(http.StatusOK)
						w.(http.Flusher).Flush()
						stream := newHTTP2Wrapper(newHTTPConn(r.Body, w), w.(http.Flusher))
						defer stream.Close()
						_, err := ReadStreamRequest(stream)
						if err != nil {
							return
						}
						sc := &serverConn{ExtendedConn: bufio.NewExtendedConn(stream)}
						_, _ = io.Copy(sc, sc)
					}),
				})
			}(c)
		}
	}()
	return srv
}

func (s *goAwayTriggerServer) Close() {
	_ = s.listener.Close()
	s.mu.Lock()
	conns := append([]net.Conn(nil), s.conns...)
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
}

// TestGoAwayDrainsActiveStreamWithoutAbort verifies that receiving a graceful GOAWAY:
// 1. Stops the draining session from accepting new requests (new streams open a fresh session).
// 2. Does NOT abort already-active streams on the draining session when Client.pick runs.
// 3. Automatically closes the draining session's socket once its active streams complete.
func TestGoAwayDrainsActiveStreamWithoutAbort(t *testing.T) {
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	srv := startGoAwayTriggerServer(t)
	dialer := &trackedDialer{addr: srv.listener.Addr().String()}
	client, err := NewClient(Options{
		Dialer:         dialer,
		Logger:         logger.NOP(),
		Protocol:       "h2mux",
		MaxConnections: 1,
		TCPTimeout:     time.Second,
	})
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}

	// Open long-lived stream 1 on session 1 and verify it works.
	activeStream, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("keep.test:80"))
	if err != nil {
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	if err := echoRoundTrip(activeStream, "before-goaway"); err != nil {
		_ = activeStream.Close()
		_ = client.Close()
		srv.Close()
		t.Fatalf("activeStream before GOAWAY: %v", err)
	}

	// Open stream 2 on the same session 1; server responds with Connection: close -> graceful GOAWAY.
	triggerStream, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("trigger.test:80"))
	if err != nil {
		_ = activeStream.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	if err := echoRoundTrip(triggerStream, "trigger"); err != nil {
		_ = triggerStream.Close()
		_ = activeStream.Close()
		_ = client.Close()
		srv.Close()
		t.Fatalf("triggerStream: %v", err)
	}
	_ = triggerStream.Close()

	// Wait until session 1 observes GOAWAY (CanTakeNewRequest becomes false while IsClosed stays false).
	deadline := time.Now().Add(2 * time.Second)
	for {
		client.access.Lock()
		var s1 abstractSession
		if el := client.connections.Front(); el != nil {
			s1 = el.Value
		}
		client.access.Unlock()
		if s1 != nil && !s1.CanTakeNewRequest() {
			if s1.IsClosed() {
				_ = activeStream.Close()
				_ = client.Close()
				srv.Close()
				t.Fatal("GOAWAY-draining session reported IsClosed()=true while activeStream is still open")
			}
			break
		}
		if time.Now().After(deadline) {
			_ = activeStream.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal("timed out waiting for session 1 to receive GOAWAY")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Open stream 3: Client.pick must leave session 1 draining and dial session 2.
	newStream, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("fresh.test:80"))
	if err != nil {
		_ = activeStream.Close()
		_ = client.Close()
		srv.Close()
		t.Fatalf("newStream after GOAWAY: %v", err)
	}
	if err := echoRoundTrip(newStream, "on-session-2"); err != nil {
		_ = newStream.Close()
		_ = activeStream.Close()
		_ = client.Close()
		srv.Close()
		t.Fatalf("newStream echo: %v", err)
	}
	if got := dialer.dials.Load(); got != 2 {
		_ = newStream.Close()
		_ = activeStream.Close()
		_ = client.Close()
		srv.Close()
		t.Fatalf("dials = %d, want 2 (fresh session after GOAWAY)", got)
	}

	// Stream 1 on the draining session 1 MUST still be completely alive!
	if err := echoRoundTrip(activeStream, "still-draining-ok"); err != nil {
		_ = newStream.Close()
		_ = activeStream.Close()
		_ = client.Close()
		srv.Close()
		t.Fatalf("activeStream aborted prematurely after GOAWAY + pick: %v", err)
	}

	// Close stream 1 -> session 1 must finish draining and close its socket automatically (openConns: 2 -> 1).
	_ = activeStream.Close()
	drainDeadline := time.Now().Add(2 * time.Second)
	for dialer.openConns.Load() != 1 {
		if time.Now().After(drainDeadline) {
			_ = newStream.Close()
			_ = client.Close()
			srv.Close()
			t.Fatalf("draining session 1 socket did not close after activeStream ended: openConns=%d, want 1", dialer.openConns.Load())
		}
		time.Sleep(15 * time.Millisecond)
	}

	_ = newStream.Close()
	_ = client.Close()
	srv.Close()
	waitForZeroConns(t, &dialer.openConns, 2*time.Second)
	waitForGoroutines(t, baseGoroutines, 2*time.Second)
}

// TestResetDuringDialCancelsAndDiscardsStale covers:
// 1. Reset() returns immediately without blocking behind a slow DialContext and cancels it.
// 2. A dial that ignores ctx cancellation and returns a conn after Reset() is discarded and closed.
// 3. Concurrent DialContext + Reset stress loop under -race leaves zero open sockets or goroutines.
func TestResetDuringDialCancelsAndDiscardsStale(t *testing.T) {
	t.Run("cancel_in_flight_dial", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		srv := startTrackedEchoServer(t)
		dial1Started := make(chan struct{})
		dial1Canceled := make(chan struct{})
		var dialer *trackedDialer
		dialer = &trackedDialer{
			addr: srv.listener.Addr().String(),
			hook: func(ctx context.Context, attempt int32) (net.Conn, error) {
				if attempt == 1 {
					close(dial1Started)
					<-ctx.Done()
					close(dial1Canceled)
					return nil, ctx.Err()
				}
				return dialer.dialRaw(ctx)
			},
		}

		client, err := NewClient(Options{
			Dialer:         dialer,
			Logger:         logger.NOP(),
			Protocol:       "h2mux",
			MaxConnections: 1,
			TCPTimeout:     5 * time.Second,
		})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}

		const callers = 5
		results := make(chan error, callers)
		for i := 0; i < callers; i++ {
			go func() {
				conn, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
				if err != nil {
					results <- err
					return
				}
				defer conn.Close()
				results <- echoRoundTrip(conn, "recovered-after-reset")
			}()
		}

		<-dial1Started

		resetStart := time.Now()
		client.Reset()
		if elapsed := time.Since(resetStart); elapsed > 100*time.Millisecond {
			_ = client.Close()
			srv.Close()
			t.Fatalf("Reset() blocked for %v during slow DialContext", elapsed)
		}

		select {
		case <-dial1Canceled:
		case <-time.After(500 * time.Millisecond):
			_ = client.Close()
			srv.Close()
			t.Fatal("Reset() did not cancel in-flight DialContext")
		}

		// All 5 callers retry on attempt 2, coalesce into generation 2, and succeed.
		for i := 0; i < callers; i++ {
			if err := <-results; err != nil {
				_ = client.Close()
				srv.Close()
				t.Fatalf("caller %d after Reset failed: %v", i, err)
			}
		}

		if got := dialer.dials.Load(); got != 2 {
			_ = client.Close()
			srv.Close()
			t.Fatalf("dials = %d, want 2 (1 canceled + 1 coalesced gen2)", got)
		}

		_ = client.Close()
		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})

	t.Run("discard_stale_generation_conn", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		srv := startTrackedEchoServer(t)
		dial1Started := make(chan struct{})
		releaseDial1 := make(chan struct{})
		var dialer *trackedDialer
		dialer = &trackedDialer{
			addr: srv.listener.Addr().String(),
			hook: func(ctx context.Context, attempt int32) (net.Conn, error) {
				if attempt == 1 {
					close(dial1Started)
					<-releaseDial1
					// Deliberately ignore canceled ctx and return a live TCP conn!
					return dialer.dialRaw(context.Background())
				}
				return dialer.dialRaw(ctx)
			},
		}

		client, err := NewClient(Options{
			Dialer:         dialer,
			Logger:         logger.NOP(),
			Protocol:       "h2mux",
			MaxConnections: 1,
			TCPTimeout:     5 * time.Second,
		})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}

		callerDone := make(chan error, 1)
		go func() {
			conn, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
			if err != nil {
				callerDone <- err
				return
			}
			defer conn.Close()
			callerDone <- echoRoundTrip(conn, "gen2-ok")
		}()

		<-dial1Started
		client.Reset() // bumps generation while dial 1 is still running
		close(releaseDial1)

		if err := <-callerDone; err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatalf("caller failed: %v", err)
		}
		if got := dialer.dials.Load(); got != 2 {
			_ = client.Close()
			srv.Close()
			t.Fatalf("dials = %d, want 2 (stale gen1 discarded, gen2 used)", got)
		}
		// Only gen2's socket should remain open (gen1's stale conn must have been closed).
		deadline := time.Now().Add(time.Second)
		for dialer.openConns.Load() != 1 {
			if time.Now().After(deadline) {
				_ = client.Close()
				srv.Close()
				t.Fatalf("openConns = %d, want 1 (stale conn leaked)", dialer.openConns.Load())
			}
			time.Sleep(10 * time.Millisecond)
		}

		_ = client.Close()
		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})

	t.Run("concurrent_reset_dial_race_stress", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		srv := startTrackedEchoServer(t)
		var dialer *trackedDialer
		dialer = &trackedDialer{
			addr: srv.listener.Addr().String(),
			hook: func(ctx context.Context, attempt int32) (net.Conn, error) {
				timer := time.NewTimer(5 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-timer.C:
				}
				return dialer.dialRaw(ctx)
			},
		}

		client, err := NewClient(Options{
			Dialer:         dialer,
			Logger:         logger.NOP(),
			Protocol:       "h2mux",
			MaxConnections: 2,
			MinStreams:     4,
			TCPTimeout:     500 * time.Millisecond,
		})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}

		stop := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 12; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
					conn, err := client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
					cancel()
					if err != nil {
						continue
					}
					_ = echoRoundTrip(conn, "stress")
					_ = conn.Close()
				}
			}()
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(8 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ticker.C:
					client.Reset()
				}
			}
		}()

		time.Sleep(250 * time.Millisecond)
		close(stop)
		// Also race Close() while workers are winding down.
		_ = client.Close()
		wg.Wait()

		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 3*time.Second)
		waitForGoroutines(t, baseGoroutines, 3*time.Second)
	})
}

// Test20CallerDialStormCoalesces verifies singleflight dial coalescing across 20 concurrent
// callers, maxConnections enforcement, partial caller cancellation, and full cancellation.
func Test20CallerDialStormCoalesces(t *testing.T) {
	t.Run("cold_start_20_callers_single_dial", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		srv := startTrackedEchoServer(t)
		var dialer *trackedDialer
		dialer = &trackedDialer{
			addr: srv.listener.Addr().String(),
			hook: func(ctx context.Context, attempt int32) (net.Conn, error) {
				timer := time.NewTimer(60 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-timer.C:
				}
				return dialer.dialRaw(ctx)
			},
		}

		client, err := NewClient(Options{
			Dialer:     dialer,
			Logger:     logger.NOP(),
			Protocol:   "h2mux",
			TCPTimeout: 2 * time.Second,
		})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}

		const callers = 20
		startGate := make(chan struct{})
		errCh := make(chan error, callers)
		var wg sync.WaitGroup
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-startGate
				conn, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
				if err != nil {
					errCh <- err
					return
				}
				defer conn.Close()
				errCh <- echoRoundTrip(conn, "storm-ok")
			}()
		}
		close(startGate)
		wg.Wait()
		close(errCh)

		for err := range errCh {
			if err != nil {
				_ = client.Close()
				srv.Close()
				t.Fatalf("caller failed: %v", err)
			}
		}
		if got := dialer.dials.Load(); got != 1 {
			_ = client.Close()
			srv.Close()
			t.Fatalf("20-caller cold storm performed %d dials, want 1", got)
		}

		_ = client.Close()
		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})

	t.Run("respects_max_connections_under_20_caller_storm", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		srv := startTrackedEchoServer(t)
		var dialer *trackedDialer
		dialer = &trackedDialer{
			addr: srv.listener.Addr().String(),
			hook: func(ctx context.Context, attempt int32) (net.Conn, error) {
				if attempt >= 2 {
					timer := time.NewTimer(60 * time.Millisecond)
					defer timer.Stop()
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-timer.C:
					}
				}
				return dialer.dialRaw(ctx)
			},
		}

		client, err := NewClient(Options{
			Dialer:         dialer,
			Logger:         logger.NOP(),
			Protocol:       "h2mux",
			MaxConnections: 2,
			MinStreams:     2,
			TCPTimeout:     2 * time.Second,
		})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}

		// Hold 2 active streams on session 1 so numStreams == minStreams (2),
		// causing the next burst to want session 2 up to maxConnections == 2.
		var held []net.Conn
		for i := 0; i < 2; i++ {
			c, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
			if err != nil {
				_ = client.Close()
				srv.Close()
				t.Fatal(err)
			}
			if err := echoRoundTrip(c, "hold"); err != nil {
				_ = c.Close()
				_ = client.Close()
				srv.Close()
				t.Fatal(err)
			}
			held = append(held, c)
		}

		const callers = 20
		startGate := make(chan struct{})
		errCh := make(chan error, callers)
		var wg sync.WaitGroup
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-startGate
				conn, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
				if err != nil {
					errCh <- err
					return
				}
				defer conn.Close()
				errCh <- echoRoundTrip(conn, "burst")
			}()
		}
		close(startGate)
		wg.Wait()
		close(errCh)

		for _, c := range held {
			_ = c.Close()
		}
		for err := range errCh {
			if err != nil {
				_ = client.Close()
				srv.Close()
				t.Fatalf("burst caller failed: %v", err)
			}
		}
		if got := dialer.dials.Load(); got != 2 {
			_ = client.Close()
			srv.Close()
			t.Fatalf("dials = %d, want 2 (must not exceed MaxConnections=2)", got)
		}

		_ = client.Close()
		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})

	t.Run("first_caller_cancel_does_not_abort_others", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		srv := startTrackedEchoServer(t)
		var dialer *trackedDialer
		dialer = &trackedDialer{
			addr: srv.listener.Addr().String(),
			hook: func(ctx context.Context, attempt int32) (net.Conn, error) {
				timer := time.NewTimer(80 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-timer.C:
				}
				return dialer.dialRaw(ctx)
			},
		}

		client, err := NewClient(Options{
			Dialer:     dialer,
			Logger:     logger.NOP(),
			Protocol:   "h2mux",
			TCPTimeout: 2 * time.Second,
		})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}

		firstCtx, firstCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer firstCancel()
		firstErr := make(chan error, 1)
		go func() {
			_, err := client.DialContext(firstCtx, N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
			firstErr <- err
		}()

		// Give caller 0 a moment to start the dial, then join with 19 other callers.
		time.Sleep(5 * time.Millisecond)
		const others = 19
		otherErrs := make(chan error, others)
		var wg sync.WaitGroup
		for i := 0; i < others; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				conn, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
				if err != nil {
					otherErrs <- err
					return
				}
				defer conn.Close()
				otherErrs <- echoRoundTrip(conn, "survived-first-cancel")
			}()
		}

		if err := <-firstErr; !errors.Is(err, context.DeadlineExceeded) {
			_ = client.Close()
			srv.Close()
			t.Fatalf("first caller err = %v, want context.DeadlineExceeded", err)
		}
		wg.Wait()
		close(otherErrs)
		for err := range otherErrs {
			if err != nil {
				_ = client.Close()
				srv.Close()
				t.Fatalf("other caller failed when first caller canceled: %v", err)
			}
		}
		if got := dialer.dials.Load(); got != 1 {
			_ = client.Close()
			srv.Close()
			t.Fatalf("dials = %d, want 1", got)
		}

		_ = client.Close()
		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})

	t.Run("all_callers_cancel_aborts_dial", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		dialCanceled := make(chan struct{})
		dialer := &trackedDialer{
			hook: func(ctx context.Context, attempt int32) (net.Conn, error) {
				<-ctx.Done()
				close(dialCanceled)
				return nil, ctx.Err()
			},
		}

		client, err := NewClient(Options{
			Dialer:     dialer,
			Logger:     logger.NOP(),
			Protocol:   "h2mux",
			TCPTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}

		const callers = 3
		var wg sync.WaitGroup
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
				defer cancel()
				_, _ = client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
			}()
		}
		wg.Wait()

		select {
		case <-dialCanceled:
		case <-time.After(500 * time.Millisecond):
			_ = client.Close()
			t.Fatal("in-flight dial was not canceled after all waiters canceled")
		}

		_ = client.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})
}

// TestClientWriteByteTimeoutRecoversWithoutLeaks verifies end-to-end through mux.Client
// that a blackholed upload stalls at most writeByteTimeout, closes the dead session,
// and leaves zero leaked sockets or goroutines.
func TestClientWriteByteTimeoutRecoversWithoutLeaks(t *testing.T) {
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	srv := startTrackedEchoServer(t)
	var activeBlock *stallWriteConn
	var mu sync.Mutex
	var dialer *trackedDialer
	dialer = &trackedDialer{
		addr: srv.listener.Addr().String(),
		hook: func(ctx context.Context, attempt int32) (net.Conn, error) {
			raw, err := dialer.dialRaw(ctx)
			if err != nil {
				return nil, err
			}
			if attempt == 1 {
				sc := newStallWriteConn(raw)
				mu.Lock()
				activeBlock = sc
				mu.Unlock()
				return sc, nil
			}
			return raw, nil
		},
	}

	client, err := NewClient(Options{
		Dialer:         dialer,
		Logger:         logger.NOP(),
		Protocol:       "h2mux",
		MaxConnections: 1,
		TCPTimeout:     time.Second,
	})
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	client.health.writeByteTimeout = 150 * time.Millisecond
	client.health.pingTimeout = 150 * time.Millisecond

	c1, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
	if err != nil {
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	if err := echoRoundTrip(c1, "warm"); err != nil {
		_ = c1.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}

	// Stall all future writes on session 1 (simulates dead Wi-Fi send buffer full).
	mu.Lock()
	activeBlock.stall.Store(true)
	mu.Unlock()

	// Write enough data on c1 so http2 enters blocked writeWithByteTimeout.
	errCh := make(chan error, 1)
	go func() {
		bufData := make([]byte, 32<<10)
		for {
			if _, err := c1.Write(bufData); err != nil {
				errCh <- err
				return
			}
		}
	}()

	select {
	case err := <-errCh:
		if err == nil {
			_ = c1.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal("expected write error after writeByteTimeout")
		}
	case <-time.After(2 * time.Second):
		_ = c1.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal("upload hung indefinitely despite writeByteTimeout")
	}
	_ = c1.Close()

	// Subsequent stream must dial session 2 cleanly and succeed.
	c2, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
	if err != nil {
		_ = client.Close()
		srv.Close()
		t.Fatalf("recovery DialContext failed: %v", err)
	}
	if err := echoRoundTrip(c2, "recovered"); err != nil {
		_ = c2.Close()
		_ = client.Close()
		srv.Close()
		t.Fatalf("recovery echo failed: %v", err)
	}
	_ = c2.Close()

	if got := dialer.dials.Load(); got != 2 {
		_ = client.Close()
		srv.Close()
		t.Fatalf("dials = %d, want 2", got)
	}

	_ = client.Close()
	srv.Close()
	waitForZeroConns(t, &dialer.openConns, 2*time.Second)
	waitForGoroutines(t, baseGoroutines, 2*time.Second)
}

type stallWriteConn struct {
	net.Conn
	stall atomic.Bool

	mu            sync.Mutex
	writeDeadline time.Time
	deadlineCh    chan struct{}
	closed        chan struct{}
	closeOnce     sync.Once
}

func newStallWriteConn(c net.Conn) *stallWriteConn {
	return &stallWriteConn{
		Conn:       c,
		deadlineCh: make(chan struct{}),
		closed:     make(chan struct{}),
	}
}

func (c *stallWriteConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	close(c.deadlineCh)
	c.deadlineCh = make(chan struct{})
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *stallWriteConn) Write(p []byte) (int, error) {
	if !c.stall.Load() {
		return c.Conn.Write(p)
	}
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

func (c *stallWriteConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}
