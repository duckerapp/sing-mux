package mux

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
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

// TestUnackedSinceDisarmsAfterIdleWriteAndDetectsLaterBlackhole verifies that:
// 1. An idle peerless write whose unacked timer expires with 0 live streams clears
//    unackedSince instead of permanently disarming the detector for future active streams.
// 2. Unread response body close (>256 KiB WINDOW_UPDATE after forgetStreamID) disarms
//    unackedSince immediately while idle and keeps blackhole detection armed afterward.
func TestUnackedSinceDisarmsAfterIdleWriteAndDetectsLaterBlackhole(t *testing.T) {
	t.Run("idle_write_expiry_rearms_for_later_active_blackhole", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		srv := startTrackedEchoServer(t)
		var holesMu sync.Mutex
		var holes []*holeConn
		dialer := &trackedDialer{addr: srv.listener.Addr().String()}
		dialer.hook = func(ctx context.Context, attempt int32) (net.Conn, error) {
			raw, err := dialer.dialRaw(ctx)
			if err != nil {
				return nil, err
			}
			h := &holeConn{Conn: raw}
			holesMu.Lock()
			holes = append(holes, h)
			holesMu.Unlock()
			return h, nil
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
		client.health = healthConfig{
			probeIdle:      30 * time.Second,
			probeMin:       100 * time.Millisecond,
			probeMax:       150 * time.Millisecond,
			probeDefault:   100 * time.Millisecond,
			condemnAfter:   150 * time.Millisecond,
			condemnPoll:    20 * time.Millisecond,
			unackedTimeout: 80 * time.Millisecond,
		}

		warm, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("warm.test:80"))
		if err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		if err := echoRoundTrip(warm, "warm"); err != nil {
			_ = warm.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		if err := N.CloseWrite(warm); err != nil {
			_ = warm.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, warm)
		_ = warm.Close()

		s1 := firstCheckedSession(client)
		deadline := time.Now().Add(500 * time.Millisecond)
		for s1.liveStreams() != 0 || s1.conn.timerArmed.Load() {
			if time.Now().After(deadline) {
				_ = client.Close()
				srv.Close()
				t.Fatal("session did not reach idle")
			}
			time.Sleep(5 * time.Millisecond)
		}

		// Simulate an idle write that arms unackedSince while liveStreams() == 0 (e.g. yamux
		// keepalive or peerless control frame) and wait for onTimer -> onUnacked to fire.
		s1.conn.unackedSince.Store(time.Now().UnixNano())
		s1.conn.armTimer()

		deadline = time.Now().Add(500 * time.Millisecond)
		for s1.conn.unackedSince.Load() != 0 || s1.conn.timerArmed.Load() {
			if time.Now().After(deadline) {
				_ = client.Close()
				srv.Close()
				t.Fatalf("idle unackedSince was not cleared after expiry (since=%d armed=%v)",
					s1.conn.unackedSince.Load(), s1.conn.timerArmed.Load())
			}
			time.Sleep(10 * time.Millisecond)
		}
		if s1.IsClosed() || s1.isSuspect() {
			_ = client.Close()
			srv.Close()
			t.Fatal("idle session should remain healthy after idle unackedSince expiry")
		}

		// Now open a real stream on the SAME session, blackhole the link, and write once.
		// Before the fix, unackedSince stayed non-zero with timerArmed=false so this hung forever.
		active, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("active.test:80"))
		if err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		if err := echoRoundTrip(active, "ok"); err != nil {
			_ = active.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		if got := dialer.dials.Load(); got != 1 {
			_ = active.Close()
			_ = client.Close()
			srv.Close()
			t.Fatalf("expected session reuse (dials=1), got %d", got)
		}

		holesMu.Lock()
		holes[0].frozen.Store(true)
		holesMu.Unlock()

		if _, err := active.Write([]byte("into-blackhole")); err != nil {
			_ = active.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}

		readErr := make(chan error, 1)
		go func() {
			_, err := active.Read(make([]byte, 16))
			readErr <- err
		}()

		select {
		case err := <-readErr:
			if err == nil {
				_ = active.Close()
				_ = client.Close()
				srv.Close()
				t.Fatal("expected error reading from blackholed stream")
			}
		case <-time.After(1500 * time.Millisecond):
			_ = active.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal("unackedSince stayed disarmed after prior idle write")
		}

		_ = active.Close()
		_ = client.Close()
		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})

	t.Run("unread_close_window_update_zero_idle_wakeup", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		// Server sends 300 KiB and closes its write side on each stream.
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		var srvWg sync.WaitGroup
		var srvConnsMu sync.Mutex
		var srvConns []net.Conn
		srvWg.Add(1)
		go func() {
			defer srvWg.Done()
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				srvConnsMu.Lock()
				srvConns = append(srvConns, c)
				srvConnsMu.Unlock()
				srvWg.Add(1)
				go func(conn net.Conn) {
					defer srvWg.Done()
					defer conn.Close()
					req, err := ReadRequest(conn)
					if err != nil || req.Protocol != ProtocolH2Mux {
						return
					}
					h2s := &http2.Server{IdleTimeout: 30 * time.Second, MaxReadFrameSize: buf.BufferSize}
					h2s.ServeConn(conn, &http2.ServeConnOpts{
						Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							w.WriteHeader(http.StatusOK)
							w.(http.Flusher).Flush()
							stream := newHTTP2Wrapper(newHTTPConn(r.Body, w), w.(http.Flusher))
							defer stream.Close()
							if _, err := ReadStreamRequest(stream); err != nil {
								return
							}
							sc := &serverConn{ExtendedConn: bufio.NewExtendedConn(stream)}
							// Wait for client's 1-byte trigger, then send 300 KiB and return (END_STREAM).
							b := make([]byte, 1)
							if _, err := io.ReadFull(sc, b); err != nil {
								return
							}
							payload := make([]byte, 300<<10)
							_, _ = sc.Write(payload)
						}),
					})
				}(c)
			}
		}()
		closeSrv := func() {
			_ = ln.Close()
			srvConnsMu.Lock()
			conns := append([]net.Conn(nil), srvConns...)
			srvConnsMu.Unlock()
			for _, c := range conns {
				_ = c.Close()
			}
			srvWg.Wait()
		}

		var pings atomic.Int32
		var tapWg sync.WaitGroup
		dialer := &trackedDialer{addr: ln.Addr().String()}
		dialer.hook = func(ctx context.Context, attempt int32) (net.Conn, error) {
			raw, err := dialer.dialRaw(ctx)
			if err != nil {
				return nil, err
			}
			return wrapPingTap(raw, &pings, &tapWg), nil
		}

		client, err := NewClient(Options{
			Dialer:         dialer,
			Logger:         logger.NOP(),
			Protocol:       "h2mux",
			MaxConnections: 1,
			TCPTimeout:     time.Second,
		})
		if err != nil {
			closeSrv()
			t.Fatal(err)
		}
		client.health = healthConfig{
			probeIdle:      30 * time.Second,
			probeMin:       100 * time.Millisecond,
			probeMax:       150 * time.Millisecond,
			probeDefault:   100 * time.Millisecond,
			condemnAfter:   200 * time.Millisecond,
			condemnPoll:    20 * time.Millisecond,
			unackedTimeout: 70 * time.Millisecond,
		}

		c, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("bulk.test:80"))
		if err != nil {
			_ = client.Close()
			closeSrv()
			t.Fatal(err)
		}
		if _, err := c.Write([]byte("g")); err != nil {
			_ = c.Close()
			_ = client.Close()
			closeSrv()
			t.Fatal(err)
		}
		if err := N.CloseWrite(c); err != nil {
			_ = c.Close()
			_ = client.Close()
			closeSrv()
			t.Fatal(err)
		}
		// Wait until server sent all 300 KiB + END_STREAM and forgetStreamID ran.
		s1 := firstCheckedSession(client)
		deadline := time.Now().Add(time.Second)
		for s1.liveStreams() != 0 {
			if time.Now().After(deadline) {
				_ = c.Close()
				_ = client.Close()
				closeSrv()
				t.Fatalf("stream did not finish before Close (live=%d)", s1.liveStreams())
			}
			time.Sleep(5 * time.Millisecond)
		}
		// Close without reading the 300 KiB -> transportResponseBody.Close flushes WINDOW_UPDATE(0, 300 KiB).
		_ = c.Close()

		deadline = time.Now().Add(300 * time.Millisecond)
		for s1.conn.unackedSince.Load() != 0 || s1.conn.timerArmed.Load() {
			if time.Now().After(deadline) {
				_ = client.Close()
				closeSrv()
				t.Fatalf("unacked stayed armed after unread Close WINDOW_UPDATE (since=%d armed=%v)",
					s1.conn.unackedSince.Load(), s1.conn.timerArmed.Load())
			}
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(280 * time.Millisecond)
		if got := pings.Load(); got != 0 {
			_ = client.Close()
			closeSrv()
			t.Fatalf("sent %d PINGs while idle after unread Close, want 0", got)
		}

		_ = client.Close()
		closeSrv()
		tapWg.Wait()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})
}

// TestPendingResetsDoesNotDelayDeadEmptySessionClose verifies that when a sole
// stalled stream on a dead session is cancelled by TCPTimeout, http2's pendingResets == 1
// does not force health.go into a long condemnAfter wait.
func TestPendingResetsDoesNotDelayDeadEmptySessionClose(t *testing.T) {
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	srv := startTrackedEchoServer(t)
	var holesMu sync.Mutex
	var holes []*holeConn
	dialer := &trackedDialer{addr: srv.listener.Addr().String()}
	dialer.hook = func(ctx context.Context, attempt int32) (net.Conn, error) {
		raw, err := dialer.dialRaw(ctx)
		if err != nil {
			return nil, err
		}
		h := &holeConn{Conn: raw}
		holesMu.Lock()
		holes = append(holes, h)
		holesMu.Unlock()
		return h, nil
	}

	client, err := NewClient(Options{
		Dialer:         dialer,
		Logger:         logger.NOP(),
		Protocol:       "h2mux",
		MaxConnections: 1,
		TCPTimeout:     100 * time.Millisecond,
	})
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	client.health = healthConfig{
		probeIdle:    30 * time.Second,
		probeMin:     120 * time.Millisecond,
		probeMax:     120 * time.Millisecond,
		probeDefault: 120 * time.Millisecond,
		condemnAfter: 3 * time.Second, // deliberately large: empty dead session must NOT enter condemn
		condemnPoll:  20 * time.Millisecond,
	}

	warm, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("warm.test:80"))
	if err != nil {
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	if err := echoRoundTrip(warm, "warm"); err != nil {
		_ = warm.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	_ = warm.Close()

	s1 := firstCheckedSession(client)
	deadline := time.Now().Add(500 * time.Millisecond)
	for s1.NumStreams() != 0 {
		if time.Now().After(deadline) {
			_ = client.Close()
			srv.Close()
			t.Fatal("warm stream did not clear")
		}
		time.Sleep(5 * time.Millisecond)
	}

	holesMu.Lock()
	holes[0].frozen.Store(true)
	holesMu.Unlock()

	stuck, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("stuck.test:80"))
	if err != nil {
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	if err := echoRoundTrip(stuck, "stuck"); err == nil {
		_ = stuck.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal("expected stalled stream error")
	}
	_ = stuck.Close()

	start := time.Now()
	closeDeadline := start.Add(1500 * time.Millisecond)
	for !s1.IsClosed() {
		if time.Now().After(closeDeadline) {
			_ = client.Close()
			srv.Close()
			t.Fatalf("empty dead session lingered past probe (NumStreams=%d live=%d suspect=%v)",
				s1.NumStreams(), s1.liveStreams(), s1.isSuspect())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		_ = client.Close()
		srv.Close()
		t.Fatalf("empty dead session took %v to close (likely entered 3s condemn due to pendingResets)", elapsed)
	}

	_ = client.Close()
	srv.Close()
	waitForZeroConns(t, &dialer.openConns, 2*time.Second)
	waitForGoroutines(t, baseGoroutines, 2*time.Second)
}

type fakePingerSession struct {
	mu       sync.Mutex
	closed   bool
	streams  int
	openCall atomic.Int32
	pingFn   func(ctx context.Context) error
}

func (f *fakePingerSession) Open(tcpTimeout time.Duration) (net.Conn, error) {
	f.openCall.Add(1)
	c1, c2 := net.Pipe()
	_ = c2.Close()
	return c1, nil
}

func (f *fakePingerSession) Accept() (net.Conn, error) { return nil, errors.New("unsupported") }
func (f *fakePingerSession) NumStreams() int           { return f.streams }
func (f *fakePingerSession) CanTakeNewRequest() bool   { return !f.IsClosed() }
func (f *fakePingerSession) Close() error {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	return nil
}
func (f *fakePingerSession) IsClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}
func (f *fakePingerSession) ping(ctx context.Context) error {
	if f.pingFn != nil {
		return f.pingFn(ctx)
	}
	return nil
}

// TestVerifyStallCapsAtTwoProbesOnBackwardClock verifies that if wall clock jumps
// backward so lastRead stays <= stallMark even while reads advance past each probe's
// mark, verifyStall caps at 2 probes and clears quarantine.
func TestVerifyStallCapsAtTwoProbesOnBackwardClock(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	ac := newActivityConn(c1, 0)
	client := &Client{
		logger: logger.NOP(),
		health: healthConfig{
			probeMin:     50 * time.Millisecond,
			probeMax:     50 * time.Millisecond,
			probeDefault: 50 * time.Millisecond,
			condemnAfter: 200 * time.Millisecond,
			condemnPoll:  20 * time.Millisecond,
		},
	}

	var pings atomic.Int32
	baseTime := time.Now().UnixNano()
	ac.lastRead.Store(baseTime)
	futureStallMark := baseTime + int64(time.Hour)

	fake := &fakePingerSession{
		streams: 1,
		pingFn: func(ctx context.Context) error {
			n := pings.Add(1)
			// Advance lastRead past probe's mark (so probe reports alive=true with err!=nil),
			// while staying strictly below futureStallMark (simulating backward clock jump).
			ac.lastRead.Store(baseTime + int64(n)*int64(time.Millisecond))
			return errors.New("ping timeout")
		},
	}

	s := newCheckedSession(fake, ac, client)
	s.access.Lock()
	s.quarantined = true
	s.quarantineGen = 1
	s.access.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.verifyStall(1, futureStallMark)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("verifyStall did not terminate (pings=%d)", pings.Load())
	}
	if got := pings.Load(); got != 2 {
		t.Fatalf("verifyStall ran %d probes, want 2", got)
	}
	if s.isExcluded() {
		t.Fatal("quarantine was not cleared when verifyStall exited")
	}
}

type cancelOnUpstreamConn struct {
	net.Conn
	onUpstream func()
	once       sync.Once
}

func (c *cancelOnUpstreamConn) Upstream() any {
	c.once.Do(func() {
		if c.onUpstream != nil {
			c.onUpstream()
		}
	})
	return c.Conn
}

// TestBrutalExchangeCancelAtBoundaryDiscardsClosedSession verifies that cancelling
// ctx during or at the exact completion boundary of brutalExchange discards the
// closed session and never leaks goroutines or sockets.
func TestBrutalExchangeCancelAtBoundaryDiscardsClosedSession(t *testing.T) {
	runCase := func(t *testing.T, mode string) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		var srvWg sync.WaitGroup
		var srvConnsMu sync.Mutex
		var srvConns []net.Conn
		reqArrived := make(chan struct{}, 1)

		srvWg.Add(1)
		go func() {
			defer srvWg.Done()
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				srvConnsMu.Lock()
				srvConns = append(srvConns, c)
				srvConnsMu.Unlock()
				srvWg.Add(1)
				go func(conn net.Conn) {
					defer srvWg.Done()
					defer conn.Close()
					req, err := ReadRequest(conn)
					if err != nil || req.Protocol != ProtocolH2Mux {
						return
					}
					srvSession := newH2MuxServer(conn)
					defer srvSession.Close()
					stream, err := srvSession.Accept()
					if err != nil {
						return
					}
					defer stream.Close()
					wrapped := &wrapStream{stream}
					sreq, err := ReadStreamRequest(wrapped)
					if err != nil || sreq.Destination.Fqdn != BrutalExchangeDomain {
						return
					}
					sc := &serverConn{ExtendedConn: bufio.NewExtendedConn(wrapped)}
					if _, err := ReadBrutalRequest(sc); err != nil {
						return
					}
					select {
					case reqArrived <- struct{}{}:
					default:
					}
					if mode == "cancel_after_reply_before_return" {
						if err := WriteBrutalResponse(sc, BrutalMinSpeedBPS, true, ""); err != nil {
							return
						}
						_, _ = io.Copy(io.Discard, sc)
					} else {
						// Block until client disconnects after cancel.
						_, _ = io.Copy(io.Discard, sc)
					}
				}(c)
			}
		}()
		closeSrv := func() {
			_ = ln.Close()
			srvConnsMu.Lock()
			conns := append([]net.Conn(nil), srvConns...)
			srvConnsMu.Unlock()
			for _, c := range conns {
				_ = c.Close()
			}
			srvWg.Wait()
		}

		ctx, cancel := context.WithCancel(context.Background())
		dialer := &trackedDialer{addr: ln.Addr().String()}
		if mode == "cancel_after_reply_before_return" {
			dialer.hook = func(dctx context.Context, attempt int32) (net.Conn, error) {
				raw, err := dialer.dialRaw(dctx)
				if err != nil {
					return nil, err
				}
				// SetBrutalOptions walks Upstream() right after ReadBrutalResponse succeeds
				// and immediately before brutalExchange returns nil: cancelling here exercises
				// the exact completion boundary deterministically.
				return &cancelOnUpstreamConn{Conn: raw, onUpstream: cancel}, nil
			}
		}

		client, err := NewClient(Options{
			Dialer:         dialer,
			Logger:         logger.NOP(),
			Protocol:       "h2mux",
			MaxConnections: 1,
			TCPTimeout:     time.Second,
			Brutal: BrutalOptions{
				Enabled:    true,
				SendBPS:    BrutalMinSpeedBPS,
				ReceiveBPS: BrutalMinSpeedBPS,
			},
		})
		if err != nil {
			cancel()
			closeSrv()
			t.Fatal(err)
		}

		if mode == "cancel_during_exchange" {
			go func() {
				<-reqArrived
				cancel()
			}()
		}

		session, err := client.dialSession(ctx)
		cancel()
		if err == nil {
			_ = session.Close()
			_ = client.Close()
			closeSrv()
			t.Fatalf("%s: dialSession unexpectedly succeeded after ctx cancel", mode)
		}

		_ = client.Close()
		closeSrv()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	}

	t.Run("cancel_during_exchange", func(t *testing.T) { runCase(t, "cancel_during_exchange") })
	t.Run("cancel_after_reply_before_return", func(t *testing.T) { runCase(t, "cancel_after_reply_before_return") })
}

type toctouQuarantineSession struct {
	fakePingerSession
	onCheck func()
}

func (s *toctouQuarantineSession) CanTakeNewRequest() bool {
	if s.onCheck != nil {
		s.onCheck()
	}
	return s.fakePingerSession.CanTakeNewRequest()
}

// TestCheckedSessionOpenFailsFastWhenExcluded verifies that checkedSession.Open
// fails fast with net.ErrClosed when quarantined or suspect, closing the microsecond
// TOCTOU between Client.pick and Open so openStream retries.
func TestCheckedSessionOpenFailsFastWhenExcluded(t *testing.T) {
	t.Run("unit_quarantined_and_suspect", func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		ac := newActivityConn(c1, 0)
		fake := &fakePingerSession{}
		client := &Client{logger: logger.NOP(), health: defaultHealth}
		s := newCheckedSession(fake, ac, client)

		// Quarantined -> fast-fail without delegating.
		s.access.Lock()
		s.quarantined = true
		s.access.Unlock()
		if _, err := s.Open(time.Second); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("quarantined Open err = %v, want net.ErrClosed", err)
		}
		if got := fake.openCall.Load(); got != 0 {
			t.Fatalf("inner Open called %d times while quarantined, want 0", got)
		}

		// Suspect -> fast-fail without delegating.
		s.access.Lock()
		s.quarantined = false
		s.suspect = true
		s.access.Unlock()
		if _, err := s.Open(time.Second); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("suspect Open err = %v, want net.ErrClosed", err)
		}
		if got := fake.openCall.Load(); got != 0 {
			t.Fatalf("inner Open called %d times while suspect, want 0", got)
		}

		// Healthy -> delegates normally.
		s.access.Lock()
		s.suspect = false
		s.access.Unlock()
		conn, err := s.Open(time.Second)
		if err != nil {
			t.Fatalf("healthy Open err = %v", err)
		}
		_ = conn.Close()
		if got := fake.openCall.Load(); got != 1 {
			t.Fatalf("inner Open called %d times when healthy, want 1", got)
		}
	})

	t.Run("openStream_retries_on_pick_to_open_toctou", func(t *testing.T) {
		srv := startTrackedEchoServer(t)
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

		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()
		ac := newActivityConn(c1, 0)
		inner := &toctouQuarantineSession{}
		stale := newCheckedSession(inner, ac, client)
		// Flip quarantined=true right after checkedSession.CanTakeNewRequest checked !isExcluded(),
		// reproducing the pick->Open TOCTOU deterministically.
		inner.onCheck = func() {
			stale.access.Lock()
			stale.quarantined = true
			stale.access.Unlock()
		}
		client.access.Lock()
		client.connections.PushBack(stale)
		client.access.Unlock()

		conn, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("retry.test:80"))
		if err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatalf("DialContext did not transparently retry past newly-quarantined session: %v", err)
		}
		if err := echoRoundTrip(conn, "recovered"); err != nil {
			_ = conn.Close()
			_ = client.Close()
			srv.Close()
			t.Fatalf("echo on fresh session failed: %v", err)
		}
		_ = conn.Close()

		if got := inner.openCall.Load(); got != 0 {
			_ = client.Close()
			srv.Close()
			t.Fatalf("excluded session inner Open called %d times, want 0", got)
		}
		if got := dialer.dials.Load(); got != 1 {
			_ = client.Close()
			srv.Close()
			t.Fatalf("dials = %d, want 1 fresh session dial", got)
		}

		_ = client.Close()
		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
	})
}
