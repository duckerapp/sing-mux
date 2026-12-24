package mux

import (
	"context"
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

func firstCheckedSession(c *Client) *checkedSession {
	c.access.Lock()
	defer c.access.Unlock()
	if el := c.connections.Front(); el != nil {
		if checked, ok := el.Value.(*checkedSession); ok {
			return checked
		}
	}
	return nil
}

// controllableH2Server serves sing-mux over HTTP/2 with a per-stream hook before
// WriteHeader(200) and/or before echoing data, while still letting http2.Server
// answer PING frames immediately in its readLoop.
type controllableH2Server struct {
	listener net.Listener
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    []net.Conn
}

func startControllableH2Server(
	t *testing.T,
	beforeHeader func(streamSeq int32, r *http.Request),
	beforeEcho func(streamSeq int32),
) *controllableH2Server {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &controllableH2Server{listener: ln}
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
						if beforeHeader != nil {
							beforeHeader(seq, r)
						}
						if r.Context().Err() != nil {
							return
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
						if beforeEcho != nil {
							beforeEcho(seq)
						}
						_, _ = io.Copy(sc, sc)
					}),
				})
			}(c)
		}
	}()
	return srv
}

func (s *controllableH2Server) Close() {
	_ = s.listener.Close()
	s.mu.Lock()
	conns := append([]net.Conn(nil), s.conns...)
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
}

// delayReadConn can optionally delay every Read once armed (e.g. to simulate a slow PING reply).
type delayReadConn struct {
	net.Conn
	delay atomic.Int64 // nanoseconds
}

func (c *delayReadConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		if d := time.Duration(c.delay.Load()); d > 0 {
			time.Sleep(d)
		}
	}
	return n, err
}

func wrapPingTap(raw net.Conn, pings *atomic.Int32, wg *sync.WaitGroup) net.Conn {
	pr, pw := io.Pipe()
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer pr.Close()
		if _, err := ReadRequest(pr); err != nil {
			return
		}
		preface := make([]byte, len(http2.ClientPreface))
		if _, err := io.ReadFull(pr, preface); err != nil {
			return
		}
		fr := http2.NewFramer(io.Discard, pr)
		for {
			f, err := fr.ReadFrame()
			if err != nil {
				return
			}
			if pf, ok := f.(*http2.PingFrame); ok && !pf.IsAck() {
				pings.Add(1)
			}
		}
	}()
	return &tapWriteConn{Conn: raw, tap: pw}
}

// TestOnStallQuarantinesDeadSessionImmediately verifies that when a stream hits
// TCPTimeout on a dead session, onStall quarantines that session BEFORE unblocking
// the caller, so immediate retries and concurrent callers skip the dead session
// during the 2-3 s probe window instead of piling into it.
func TestOnStallQuarantinesDeadSessionImmediately(t *testing.T) {
	runCase := func(t *testing.T, keepActiveStream bool) {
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
			TCPTimeout:     120 * time.Millisecond,
		})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}
		client.health = healthConfig{
			probeIdle:    10 * time.Second, // fresh session: needsProbe() stays false
			probeMin:     600 * time.Millisecond,
			probeMax:     600 * time.Millisecond,
			probeDefault: 600 * time.Millisecond,
			condemnAfter: 300 * time.Millisecond,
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
		if !keepActiveStream {
			_ = warm.Close()
			time.Sleep(40 * time.Millisecond)
		}

		s1 := firstCheckedSession(client)
		if s1 == nil {
			_ = warm.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal("missing session 1")
		}

		// Freeze session 1 only (future sessions remain healthy).
		holesMu.Lock()
		holes[0].frozen.Store(true)
		holesMu.Unlock()

		// Open a stream into dead session 1: it stalls for TCPTimeout (120 ms) and triggers onStall.
		stuck, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("stuck.test:80"))
		if err != nil {
			_ = warm.Close()
			_ = client.Close()
			srv.Close()
			t.Fatalf("unexpected immediate dial error: %v", err)
		}
		if err := echoRoundTrip(stuck, "stuck"); err == nil {
			_ = stuck.Close()
			_ = warm.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal("echo on frozen session unexpectedly succeeded")
		}
		_ = stuck.Close()

		// Right after stuck fails, the 600 ms probe is still in flight; s1 MUST already be quarantined.
		if s1.CanTakeNewRequest() {
			_ = warm.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal("session 1 was not quarantined immediately upon onStall")
		}

		// A new stream right now must skip quarantined s1 and succeed on fresh session 2
		// in far less than the 600 ms probe duration.
		start := time.Now()
		fresh, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("fresh.test:80"))
		if err == nil {
			err = echoRoundTrip(fresh, "recovered")
			_ = fresh.Close()
		}
		elapsed := time.Since(start)
		if err != nil {
			_ = warm.Close()
			_ = client.Close()
			srv.Close()
			t.Fatalf("recovery stream failed during quarantine window: %v", err)
		}
		if elapsed > 300*time.Millisecond {
			_ = warm.Close()
			_ = client.Close()
			srv.Close()
			t.Fatalf("recovery stream waited %v (should bypass quarantined session immediately)", elapsed)
		}
		if got := dialer.dials.Load(); got != 2 {
			_ = warm.Close()
			_ = client.Close()
			srv.Close()
			t.Fatalf("dials = %d, want 2", got)
		}

		// Session 1 should eventually close (after probe if idle, or probe+condemnAfter if active).
		deadline := time.Now().Add(2 * time.Second)
		for !s1.IsClosed() {
			if time.Now().After(deadline) {
				_ = warm.Close()
				_ = client.Close()
				srv.Close()
				t.Fatal("dead session 1 did not close after probe/condemn")
			}
			time.Sleep(15 * time.Millisecond)
		}

		if keepActiveStream {
			if _, err := warm.Read(make([]byte, 1)); err == nil {
				_ = warm.Close()
				_ = client.Close()
				srv.Close()
				t.Fatal("active stream on closed dead session unexpectedly read data")
			}
			_ = warm.Close()
		}

		_ = client.Close()
		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	}

	t.Run("idle_session", func(t *testing.T) { runCase(t, false) })
	t.Run("with_active_stream", func(t *testing.T) { runCase(t, true) })
}

// TestOnStallQuarantineFalsePositiveSlowLiveSession verifies that a false-positive
// stall on a slow/congested live session:
// 1. Does NOT abort already-active streams on that session.
// 2. Clears quarantine as soon as the PING succeeds, returning the session to rotation.
func TestOnStallQuarantineFalsePositiveSlowLiveSession(t *testing.T) {
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	releaseSlow := make(chan struct{})
	srv := startControllableH2Server(
		t,
		func(seq int32, r *http.Request) {
			if seq == 2 {
				select {
				case <-releaseSlow:
				case <-r.Context().Done():
				}
			}
		},
		nil,
	)

	dialer := &trackedDialer{addr: srv.listener.Addr().String()}
	client, err := NewClient(Options{
		Dialer:         dialer,
		Logger:         logger.NOP(),
		Protocol:       "h2mux",
		MaxConnections: 1,
		TCPTimeout:     120 * time.Millisecond,
	})
	if err != nil {
		close(releaseSlow)
		srv.Close()
		t.Fatal(err)
	}
	client.health = healthConfig{
		probeIdle:    10 * time.Second,
		probeMin:     250 * time.Millisecond,
		probeMax:     400 * time.Millisecond,
		probeDefault: 300 * time.Millisecond,
		condemnAfter: 500 * time.Millisecond,
		condemnPoll:  20 * time.Millisecond,
	}

	// Stream 1: live long-lived stream on session 1.
	active, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("live.test:80"))
	if err != nil {
		close(releaseSlow)
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	if err := echoRoundTrip(active, "before-stall"); err != nil {
		close(releaseSlow)
		_ = active.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	s1 := firstCheckedSession(client)
	if s1 == nil {
		close(releaseSlow)
		_ = active.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal("missing session 1")
	}

	// Stream 2: server intentionally stalls headers past TCPTimeout (120 ms), firing onStall,
	// while the HTTP/2 connection itself is healthy and answers PING immediately.
	slow, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("slow.test:80"))
	if err != nil {
		close(releaseSlow)
		_ = active.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	if err := echoRoundTrip(slow, "slow"); err == nil {
		close(releaseSlow)
		_ = slow.Close()
		_ = active.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal("intentionally stalled stream unexpectedly succeeded")
	}
	_ = slow.Close()
	close(releaseSlow)

	// Wait for the probe PING to confirm liveness and lift the temporary quarantine.
	deadline := time.Now().Add(time.Second)
	for !s1.CanTakeNewRequest() {
		if time.Now().After(deadline) {
			_ = active.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal("live session remained quarantined after healthy PING")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Existing stream 1 must remain completely undisturbed.
	if err := echoRoundTrip(active, "after-stall-still-live"); err != nil {
		_ = active.Close()
		_ = client.Close()
		srv.Close()
		t.Fatalf("active stream was hurt by false-positive onStall: %v", err)
	}

	// A new stream reuses session 1 (no unnecessary redial).
	reused, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("reuse.test:80"))
	if err != nil {
		_ = active.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	if err := echoRoundTrip(reused, "reused-ok"); err != nil {
		_ = reused.Close()
		_ = active.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	_ = reused.Close()
	_ = active.Close()

	if got := dialer.dials.Load(); got != 1 {
		_ = client.Close()
		srv.Close()
		t.Fatalf("dials = %d, want 1 (slow live session should be reused)", got)
	}

	_ = client.Close()
	srv.Close()
	waitForZeroConns(t, &dialer.openConns, 2*time.Second)
	waitForGoroutines(t, baseGoroutines, 2*time.Second)
}

// TestPostSleepIdleProbeDoesNotQuarantineUpfront confirms D-687's constraint that
// post-sleep idle probes (needsProbe in offer) do not quarantine the session upfront,
// so concurrent post-sleep callers coalesce onto the same single probe and reuse the session.
func TestPostSleepIdleProbeDoesNotQuarantineUpfront(t *testing.T) {
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	srv := startTrackedEchoServer(t)
	var delayConn *delayReadConn
	var mu sync.Mutex
	dialer := &trackedDialer{addr: srv.listener.Addr().String()}
	dialer.hook = func(ctx context.Context, attempt int32) (net.Conn, error) {
		raw, err := dialer.dialRaw(ctx)
		if err != nil {
			return nil, err
		}
		d := &delayReadConn{Conn: raw}
		mu.Lock()
		delayConn = d
		mu.Unlock()
		return d, nil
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
		probeIdle:    40 * time.Millisecond,
		probeMin:     400 * time.Millisecond,
		probeMax:     600 * time.Millisecond,
		probeDefault: 500 * time.Millisecond,
		condemnAfter: 500 * time.Millisecond,
		condemnPoll:  20 * time.Millisecond,
	}

	s0, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("warm.test:80"))
	if err != nil {
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	if err := echoRoundTrip(s0, "warm"); err != nil {
		_ = s0.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	_ = s0.Close()
	time.Sleep(80 * time.Millisecond) // > probeIdle

	// Slow the PING reply so 5 callers overlap while the idle probe is in flight.
	mu.Lock()
	delayConn.delay.Store(int64(150 * time.Millisecond))
	mu.Unlock()

	s1 := firstCheckedSession(client)
	var wg sync.WaitGroup
	errs := make(chan error, 5)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("wake.test:80"))
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			errs <- echoRoundTrip(c, "wake")
		}()
	}
	time.Sleep(40 * time.Millisecond)
	if s1.isExcluded() {
		t.Error("post-sleep idle probe unexpectedly quarantined session upfront")
	}
	mu.Lock()
	delayConn.delay.Store(0)
	mu.Unlock()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatalf("post-sleep caller failed: %v", err)
		}
	}
	if got := dialer.dials.Load(); got != 1 {
		_ = client.Close()
		srv.Close()
		t.Fatalf("dials = %d, want 1 (concurrent post-sleep callers should coalesce on session 1)", got)
	}

	_ = client.Close()
	srv.Close()
	waitForZeroConns(t, &dialer.openConns, 2*time.Second)
	waitForGoroutines(t, baseGoroutines, 2*time.Second)
}

// TestOfferAndProbeRespectCtxCancellation verifies that canceling caller ctx returns
// immediately from Client.offer() / checkedSession.probe() without killing a live session
// and while still letting the background probe evict a dead session.
func TestOfferAndProbeRespectCtxCancellation(t *testing.T) {
	t.Run("live_session_survives_caller_cancel", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		srv := startTrackedEchoServer(t)
		var dconn *delayReadConn
		var mu sync.Mutex
		dialer := &trackedDialer{addr: srv.listener.Addr().String()}
		dialer.hook = func(ctx context.Context, attempt int32) (net.Conn, error) {
			raw, err := dialer.dialRaw(ctx)
			if err != nil {
				return nil, err
			}
			d := &delayReadConn{Conn: raw}
			mu.Lock()
			dconn = d
			mu.Unlock()
			return d, nil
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
			probeIdle:    30 * time.Millisecond,
			probeMin:     600 * time.Millisecond,
			probeMax:     800 * time.Millisecond,
			probeDefault: 700 * time.Millisecond,
			condemnAfter: 500 * time.Millisecond,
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
		time.Sleep(60 * time.Millisecond) // > probeIdle

		// Delay server->client PING ACK by 220 ms.
		mu.Lock()
		dconn.delay.Store(int64(220 * time.Millisecond))
		mu.Unlock()

		// Caller 1 cancels after 50 ms while waiting in offer -> probe.
		ctx1, cancel1 := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel1()
		start := time.Now()
		_, err = client.DialContext(ctx1, N.NetworkTCP, M.ParseSocksaddr("cancel.test:80"))
		elapsed := time.Since(start)
		if err == nil {
			_ = client.Close()
			srv.Close()
			t.Fatal("expected deadline exceeded on canceled offer/probe")
		}
		if elapsed > 160*time.Millisecond {
			_ = client.Close()
			srv.Close()
			t.Fatalf("canceled offer/probe waited %v, want fast return (~50ms)", elapsed)
		}

		// Already-canceled ctx must fail immediately without touching session.
		canceledCtx, cancelNow := context.WithCancel(context.Background())
		cancelNow()
		if _, err := client.DialContext(canceledCtx, N.NetworkTCP, M.ParseSocksaddr("already.test:80")); err != context.Canceled {
			_ = client.Close()
			srv.Close()
			t.Fatalf("expected context.Canceled, got %v", err)
		}

		// Caller 2 (uncanceled) waits for the shared probe to finish and reuses live session 1.
		mu.Lock()
		dconn.delay.Store(0)
		mu.Unlock()
		c2, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("ok.test:80"))
		if err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatalf("caller 2 failed after caller 1 cancel: %v", err)
		}
		if err := echoRoundTrip(c2, "alive"); err != nil {
			_ = c2.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		_ = c2.Close()

		if got := dialer.dials.Load(); got != 1 {
			_ = client.Close()
			srv.Close()
			t.Fatalf("dials = %d, want 1 (caller 1 cancel must not kill live session 1)", got)
		}

		_ = client.Close()
		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})

	t.Run("dead_session_still_evicted_after_caller_cancel", func(t *testing.T) {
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
			TCPTimeout:     500 * time.Millisecond,
		})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}
		client.health = healthConfig{
			probeIdle:    30 * time.Millisecond,
			probeMin:     250 * time.Millisecond,
			probeMax:     300 * time.Millisecond,
			probeDefault: 250 * time.Millisecond,
			condemnAfter: 300 * time.Millisecond,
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
		time.Sleep(60 * time.Millisecond) // > probeIdle

		s1 := firstCheckedSession(client)
		holesMu.Lock()
		holes[0].frozen.Store(true)
		holesMu.Unlock()

		// Caller cancels at 40 ms while probe (250 ms) is running on dead s1.
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		start := time.Now()
		if _, err := client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr("dead.test:80")); err == nil {
			_ = client.Close()
			srv.Close()
			t.Fatal("expected timeout error")
		}
		if elapsed := time.Since(start); elapsed > 150*time.Millisecond {
			_ = client.Close()
			srv.Close()
			t.Fatalf("canceled wait took %v, want ~40ms", elapsed)
		}

		// Background probe must still finish and close dead idle s1.
		deadline := time.Now().Add(time.Second)
		for !s1.IsClosed() {
			if time.Now().After(deadline) {
				_ = client.Close()
				srv.Close()
				t.Fatal("background probe did not close dead session after caller canceled")
			}
			time.Sleep(15 * time.Millisecond)
		}

		_ = client.Close()
		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})
}

// TestUnackedSinceDetectsActiveStreamBlackhole verifies that when an already-open
// stream writes into a silent Wi-Fi blackhole (zero reads, no new dials, idle << 30 s),
// activityConn's unackedSince detector triggers one PING, marks the session suspect,
// and closes the dead session quickly instead of waiting 30 s + PingTimeout.
func TestUnackedSinceDetectsActiveStreamBlackhole(t *testing.T) {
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
		probeMin:       120 * time.Millisecond,
		probeMax:       150 * time.Millisecond,
		probeDefault:   120 * time.Millisecond,
		condemnAfter:   200 * time.Millisecond,
		condemnPoll:    20 * time.Millisecond,
		unackedTimeout: 150 * time.Millisecond,
	}

	active, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("chat.test:80"))
	if err != nil {
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}
	if err := echoRoundTrip(active, "hello"); err != nil {
		_ = active.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal(err)
	}

	// Blackhole the link while stream is open; no new dials will happen.
	holesMu.Lock()
	holes[0].frozen.Store(true)
	holesMu.Unlock()

	// Single small write into blackhole, then block on Read.
	start := time.Now()
	if _, err := active.Write([]byte("one-message-into-blackhole")); err != nil {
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
			t.Fatal("expected error reading from blackholed active stream")
		}
	case <-time.After(2 * time.Second):
		_ = active.Close()
		_ = client.Close()
		srv.Close()
		t.Fatal("active stream blackhole was not detected by unackedSince")
	}
	if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
		_ = active.Close()
		_ = client.Close()
		srv.Close()
		t.Fatalf("blackhole detection took %v, expected ~470ms (unacked+probe+condemn)", elapsed)
	}

	_ = active.Close()
	_ = client.Close()
	srv.Close()
	waitForZeroConns(t, &dialer.openConns, 2*time.Second)
	waitForGoroutines(t, baseGoroutines, 2*time.Second)
}

// TestUnackedSinceZeroIdleWakeupsAndFalsePositives verifies:
// 1. Zero timer wakeups and zero extra PING frames while idle.
// 2. Slow live backend (reply delayed past unackedTimeout) triggers a harmless PING
//    and completes cleanly with zero false-positive disconnects.
// 3. Concurrent Write/Read/Close on activityConn is race- and leak-free.
func TestUnackedSinceZeroIdleWakeupsAndFalsePositives(t *testing.T) {
	t.Run("activityConn_zero_idle_wakeups", func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer c2.Close()

		var triggers atomic.Int32
		ac := newActivityConn(c1, 40*time.Millisecond)
		ac.setOnUnacked(func() {
			triggers.Add(1)
		})

		// Echo 20 write/read cycles cleanly.
		done := make(chan struct{})
		go func() {
			defer close(done)
			buf := make([]byte, 16)
			for i := 0; i < 20; i++ {
				n, err := c2.Read(buf)
				if err != nil {
					return
				}
				if _, err := c2.Write(buf[:n]); err != nil {
					return
				}
			}
		}()

		rbuf := make([]byte, 16)
		for i := 0; i < 20; i++ {
			if _, err := ac.Write([]byte("ping")); err != nil {
				t.Fatal(err)
			}
			if _, err := io.ReadFull(ac, rbuf[:4]); err != nil {
				t.Fatal(err)
			}
		}
		<-done

		if ac.unackedSince.Load() != 0 {
			t.Fatal("unackedSince not cleared after Read")
		}
		if ac.timerArmed.Load() {
			t.Fatal("timer remained armed after final Read (would wake up while idle)")
		}

		// Sit completely idle for 5x unackedTimeout: zero triggers allowed.
		time.Sleep(200 * time.Millisecond)
		if got := triggers.Load(); got != 0 {
			t.Fatalf("unacked callback fired %d times while idle, want 0", got)
		}
		if ac.timerArmed.Load() {
			t.Fatal("timer unexpectedly armed while idle")
		}
		_ = ac.Close()
	})

	t.Run("h2mux_zero_extra_pings_while_idle", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		srv := startTrackedEchoServer(t)
		var pings atomic.Int32
		var tapWg sync.WaitGroup
		dialer := &trackedDialer{addr: srv.listener.Addr().String()}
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
			srv.Close()
			t.Fatal(err)
		}
		client.health = healthConfig{
			probeIdle:      30 * time.Second,
			probeMin:       150 * time.Millisecond,
			probeMax:       200 * time.Millisecond,
			probeDefault:   150 * time.Millisecond,
			condemnAfter:   300 * time.Millisecond,
			condemnPoll:    20 * time.Millisecond,
			unackedTimeout: 60 * time.Millisecond,
		}

		// 1) Graceful stream finish (CloseWrite + EOF): 0 PINGs total and timer disarmed while idle.
		c, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("idle.test:80"))
		if err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		if err := echoRoundTrip(c, "hello"); err != nil {
			_ = c.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		if err := N.CloseWrite(c); err != nil {
			_ = c.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, c)
		_ = c.Close()

		s1 := firstCheckedSession(client)
		deadline := time.Now().Add(200 * time.Millisecond)
		for s1.conn.timerArmed.Load() {
			if time.Now().After(deadline) {
				_ = client.Close()
				srv.Close()
				t.Fatal("unacked timer remained armed after graceful stream close")
			}
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(240 * time.Millisecond) // 4x unackedTimeout
		if got := pings.Load(); got != 0 {
			_ = client.Close()
			srv.Close()
			t.Fatalf("sent %d PING frames during graceful close + idle, want 0", got)
		}

		// 2) Abrupt stream close (RST_STREAM): http2 may send one pendingResets PING on cancel,
		//    after which forgetStreamID -> ResetUnacked disarms the timer so idle sends 0 PINGs.
		c2, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("idle2.test:80"))
		if err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		if err := echoRoundTrip(c2, "abrupt"); err != nil {
			_ = c2.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		_ = c2.Close()

		deadline = time.Now().Add(200 * time.Millisecond)
		for s1.conn.timerArmed.Load() || s1.NumStreams() != 0 {
			if time.Now().After(deadline) {
				_ = client.Close()
				srv.Close()
				t.Fatal("unacked timer remained armed after abrupt stream close")
			}
			time.Sleep(5 * time.Millisecond)
		}
		pingsBeforeIdle := pings.Load()
		time.Sleep(240 * time.Millisecond) // 4x unackedTimeout
		if got := pings.Load(); got != pingsBeforeIdle {
			_ = client.Close()
			srv.Close()
			t.Fatalf("sent %d extra PING frames while idle after abrupt close, want 0", got-pingsBeforeIdle)
		}
		if s1.conn.timerArmed.Load() {
			_ = client.Close()
			srv.Close()
			t.Fatal("unacked timer unexpectedly armed while idle")
		}

		_ = client.Close()
		srv.Close()
		tapWg.Wait()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})

	t.Run("slow_live_backend_completes_without_false_positive", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		// Custom server: echoes the first message immediately (stream established, 200 OK
		// already delivered), then delays the second reply by 350 ms (> unackedTimeout 100 ms)
		// to simulate a slow live backend API while HTTP/2 PING still replies immediately.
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
							buf1 := make([]byte, 4)
							if _, err := io.ReadFull(sc, buf1); err != nil {
								return
							}
							if _, err := sc.Write(buf1); err != nil {
								return
							}
							buf2 := make([]byte, len("slow-backend-request"))
							if _, err := io.ReadFull(sc, buf2); err != nil {
								return
							}
							time.Sleep(350 * time.Millisecond)
							_, _ = sc.Write(buf2)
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
			probeMin:       150 * time.Millisecond,
			probeMax:       200 * time.Millisecond,
			probeDefault:   150 * time.Millisecond,
			condemnAfter:   300 * time.Millisecond,
			condemnPoll:    20 * time.Millisecond,
			unackedTimeout: 100 * time.Millisecond,
		}

		stream, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("slowapi.test:80"))
		if err != nil {
			_ = client.Close()
			closeSrv()
			t.Fatal(err)
		}
		// Establish stream (200 OK + first message).
		if err := echoRoundTrip(stream, "warm"); err != nil {
			_ = stream.Close()
			_ = client.Close()
			closeSrv()
			t.Fatalf("warm echo failed: %v", err)
		}
		// Second message waits 350 ms on an established stream -> triggers 1 lightweight PING at ~100 ms.
		if err := echoRoundTrip(stream, "slow-backend-request"); err != nil {
			_ = stream.Close()
			_ = client.Close()
			closeSrv()
			t.Fatalf("slow live backend stream failed: %v", err)
		}
		_ = stream.Close()

		// At least one lightweight PING should have been sent around 100 ms and answered cleanly.
		if got := pings.Load(); got < 1 {
			_ = client.Close()
			closeSrv()
			t.Fatalf("expected >= 1 unacked PING during 350ms silent wait, got %d", got)
		}
		if got := dialer.dials.Load(); got != 1 {
			_ = client.Close()
			closeSrv()
			t.Fatalf("dials = %d, want 1", got)
		}
		s1 := firstCheckedSession(client)
		if s1 == nil || s1.IsClosed() || !s1.CanTakeNewRequest() {
			_ = client.Close()
			closeSrv()
			t.Fatal("slow live session was falsely closed or excluded")
		}

		_ = client.Close()
		closeSrv()
		tapWg.Wait()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})

	t.Run("concurrent_write_read_close_race_stress", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		for iter := 0; iter < 40; iter++ {
			c1, c2 := net.Pipe()
			ac := newActivityConn(c1, 5*time.Millisecond)
			ac.setOnUnacked(func() {})

			var wg sync.WaitGroup
			wg.Add(3)
			go func() {
				defer wg.Done()
				buf := make([]byte, 8)
				for {
					n, err := c2.Read(buf)
					if err != nil {
						return
					}
					if _, err := c2.Write(buf[:n]); err != nil {
						return
					}
				}
			}()
			go func() {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					if _, err := ac.Write([]byte("abcd")); err != nil {
						return
					}
					if i%5 == 0 {
						time.Sleep(2 * time.Millisecond)
					}
				}
			}()
			go func() {
				defer wg.Done()
				buf := make([]byte, 8)
				for i := 0; i < 20; i++ {
					if _, err := ac.Read(buf); err != nil {
						return
					}
				}
			}()

			time.Sleep(7 * time.Millisecond)
			_ = ac.Close()
			_ = c2.Close()
			wg.Wait()
		}
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})
}

// TestProbeAllForceBypassesProbeIdle verifies that ProbeAllForce probes even fresh
// sessions (idle << probeIdle), evicting dead ones while preserving live ones,
// whereas ProbeAll leaves fresh sessions alone.
func TestProbeAllForceBypassesProbeIdle(t *testing.T) {
	t.Run("evicts_fresh_dead_session_while_ProbeAll_skips_it", func(t *testing.T) {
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
			TCPTimeout:     500 * time.Millisecond,
		})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}
		client.health = healthConfig{
			probeIdle:    30 * time.Second,
			probeMin:     120 * time.Millisecond,
			probeMax:     150 * time.Millisecond,
			probeDefault: 120 * time.Millisecond,
			condemnAfter: 200 * time.Millisecond,
			condemnPoll:  20 * time.Millisecond,
		}

		c, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("warm.test:80"))
		if err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		if err := echoRoundTrip(c, "warm"); err != nil {
			_ = c.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		_ = c.Close()
		time.Sleep(40 * time.Millisecond)

		s1 := firstCheckedSession(client)
		holesMu.Lock()
		holes[0].frozen.Store(true)
		holesMu.Unlock()

		// Non-forced ProbeAll respects probeIdle (30 s) and skips fresh session 1.
		ProbeAll()
		time.Sleep(250 * time.Millisecond)
		if s1.IsClosed() {
			_ = client.Close()
			srv.Close()
			t.Fatal("ProbeAll() unexpectedly closed fresh session below probeIdle")
		}

		// Forced ProbeAllForce bypasses probeIdle and closes dead session 1 quickly.
		ProbeAllForce()
		deadline := time.Now().Add(time.Second)
		for !s1.IsClosed() {
			if time.Now().After(deadline) {
				_ = client.Close()
				srv.Close()
				t.Fatal("ProbeAllForce() did not evict dead fresh session")
			}
			time.Sleep(15 * time.Millisecond)
		}

		// Subsequent stream immediately gets fresh session 2 without stalling.
		c2, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("after.test:80"))
		if err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		if err := echoRoundTrip(c2, "recovered"); err != nil {
			_ = c2.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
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
	})

	t.Run("preserves_live_fresh_session", func(t *testing.T) {
		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		srv := startTrackedEchoServer(t)
		dialer := &trackedDialer{addr: srv.listener.Addr().String()}
		client, err := NewClient(Options{
			Dialer:         dialer,
			Logger:         logger.NOP(),
			Protocol:       "h2mux",
			MaxConnections: 1,
			TCPTimeout:     500 * time.Millisecond,
		})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}
		client.health = healthConfig{
			probeIdle:    30 * time.Second,
			probeMin:     120 * time.Millisecond,
			probeMax:     150 * time.Millisecond,
			probeDefault: 120 * time.Millisecond,
			condemnAfter: 200 * time.Millisecond,
			condemnPoll:  20 * time.Millisecond,
		}

		c1, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("live1.test:80"))
		if err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		if err := echoRoundTrip(c1, "live1"); err != nil {
			_ = c1.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		_ = c1.Close()

		ProbeAllForce()
		time.Sleep(150 * time.Millisecond)

		c2, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("live2.test:80"))
		if err != nil {
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		if err := echoRoundTrip(c2, "live2"); err != nil {
			_ = c2.Close()
			_ = client.Close()
			srv.Close()
			t.Fatal(err)
		}
		_ = c2.Close()

		if got := dialer.dials.Load(); got != 1 {
			_ = client.Close()
			srv.Close()
			t.Fatalf("dials = %d, want 1 (ProbeAllForce must preserve live session)", got)
		}

		_ = client.Close()
		srv.Close()
		waitForZeroConns(t, &dialer.openConns, 2*time.Second)
		waitForGoroutines(t, baseGoroutines, 2*time.Second)
	})
}
