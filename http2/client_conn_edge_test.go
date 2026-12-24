package http2

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/http2/hpack"
)

func tcpConnPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	srvCh := make(chan net.Conn, 1)
	errCh := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		srvCh <- c
	}()

	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	var c2 net.Conn
	select {
	case c2 = <-srvCh:
	case err := <-errCh:
		_ = c1.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	return c1, c2
}

type stallableWriteConn struct {
	net.Conn
	stall atomic.Bool

	mu            sync.Mutex
	writeDeadline time.Time
	deadlineCh    chan struct{}
	closed        chan struct{}
	closeOnce     sync.Once
}

func newStallableWriteConn(c net.Conn) *stallableWriteConn {
	return &stallableWriteConn{
		Conn:       c,
		deadlineCh: make(chan struct{}),
		closed:     make(chan struct{}),
	}
}

func (c *stallableWriteConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	close(c.deadlineCh)
	c.deadlineCh = make(chan struct{})
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *stallableWriteConn) Write(p []byte) (int, error) {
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

func (c *stallableWriteConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func readClientPreface(t *testing.T, srv net.Conn) *Framer {
	t.Helper()
	preface := make([]byte, len(ClientPreface))
	if _, err := io.ReadFull(srv, preface); err != nil {
		t.Fatalf("read client preface: %v", err)
	}
	fr := NewFramer(srv, srv)
	fr.SetMaxReadFrameSize(32 << 10)
	// Read client's initial SETTINGS and WINDOW_UPDATE, reply with server SETTINGS + ACK.
	gotSettings := false
	for !gotSettings {
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatalf("read initial client frame: %v", err)
		}
		if sf, ok := f.(*SettingsFrame); ok && !sf.IsAck() {
			gotSettings = true
		}
	}
	if err := fr.WriteSettings(Setting{ID: SettingMaxFrameSize, Val: 32 << 10}); err != nil {
		t.Fatalf("write server settings: %v", err)
	}
	if err := fr.WriteSettingsAck(); err != nil {
		t.Fatalf("write settings ack: %v", err)
	}
	return fr
}

func encodeStatus200Headers() []byte {
	var buf bytes.Buffer
	enc := hpack.NewEncoder(&buf)
	_ = enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
	return buf.Bytes()
}

func readUntilFrame[T Frame](t *testing.T, fr *Framer, match func(T) bool) T {
	t.Helper()
	for {
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		if typed, ok := f.(T); ok && (match == nil || match(typed)) {
			return typed
		}
	}
}

// TestWriteByteTimeoutFlushClosesClientConn verifies that a WriteByteTimeout
// during WINDOW_UPDATE, SETTINGS ACK, or PING flushes closes ClientConn instead of
// leaving it permanently unwritable (sticky cc.werr != nil) yet open.
func TestWriteByteTimeoutFlushClosesClientConn(t *testing.T) {
	const writeTimeout = 60 * time.Millisecond

	startPair := func(t *testing.T) (*ClientConn, *stallableWriteConn, *Framer, net.Conn) {
		t.Helper()
		c1, c2 := tcpConnPair(t)
		sw := newStallableWriteConn(c1)
		tr := &Transport{
			WriteByteTimeout: writeTimeout,
			MaxReadFrameSize: 32 << 10,
		}
		ccCh := make(chan *ClientConn, 1)
		errCh := make(chan error, 1)
		go func() {
			cc, err := tr.NewClientConn(sw)
			if err != nil {
				errCh <- err
				return
			}
			ccCh <- cc
		}()
		fr := readClientPreface(t, c2)
		var cc *ClientConn
		select {
		case cc = <-ccCh:
		case err := <-errCh:
			t.Fatalf("NewClientConn: %v", err)
		}
		t.Cleanup(func() { _ = cc.Close() })
		// Wait until client processed server's initial SETTINGS and sent SETTINGS ACK.
		readUntilFrame(t, fr, func(sf *SettingsFrame) bool { return sf.IsAck() })
		<-cc.seenSettingsChan
		return cc, sw, fr, c2
	}

	openStream := func(t *testing.T, cc *ClientConn, fr *Framer, endStream bool) (*http.Response, uint32) {
		t.Helper()
		respCh := make(chan *http.Response, 1)
		errCh := make(chan error, 1)
		go func() {
			req := &http.Request{
				Method: http.MethodGet,
				URL:    &url.URL{Scheme: "https", Host: "localhost", Path: "/"},
				Header: make(http.Header),
			}
			resp, err := cc.RoundTrip(req)
			if err != nil {
				errCh <- err
				return
			}
			respCh <- resp
		}()
		hf := readUntilFrame(t, fr, func(*HeadersFrame) bool { return true })
		if err := fr.WriteHeaders(HeadersFrameParam{
			StreamID:      hf.StreamID,
			BlockFragment: encodeStatus200Headers(),
			EndHeaders:    true,
			EndStream:     endStream,
		}); err != nil {
			t.Fatalf("write response headers: %v", err)
		}
		select {
		case resp := <-respCh:
			return resp, hf.StreamID
		case err := <-errCh:
			t.Fatalf("RoundTrip: %v", err)
			return nil, 0
		}
	}

	t.Run("transportResponseBody_Read", func(t *testing.T) {
		cc, sw, fr, _ := startPair(t)
		resp, sid := openStream(t, cc, fr, false)

		chunk := make([]byte, 30<<10)
		for i := 0; i < 10; i++ {
			if err := fr.WriteData(sid, false, chunk); err != nil {
				t.Fatalf("write data %d: %v", i, err)
			}
		}

		body := resp.Body.(transportResponseBody)
		deadline := time.Now().Add(time.Second)
		for body.cs.bufPipe.Len() < 300<<10 {
			if time.Now().After(deadline) {
				t.Fatalf("buffered %d bytes, want %d", body.cs.bufPipe.Len(), 300<<10)
			}
			time.Sleep(5 * time.Millisecond)
		}

		sw.stall.Store(true)

		// Reading >= 256 KiB triggers WINDOW_UPDATE flush, which hits WriteByteTimeout.
		buf := make([]byte, 32<<10)
		for total := 0; total < 288<<10; {
			n, err := resp.Body.Read(buf)
			total += n
			if err != nil {
				break
			}
		}

		if !cc.State().Closed {
			t.Fatal("ClientConn stayed open after WriteByteTimeout in transportResponseBody.Read")
		}
		if cc.CanTakeNewRequest() {
			t.Fatal("ClientConn still accepts requests after WriteByteTimeout in Read")
		}
	})

	t.Run("transportResponseBody_Close", func(t *testing.T) {
		cc, sw, fr, _ := startPair(t)
		resp, sid := openStream(t, cc, fr, false)

		chunk := make([]byte, 30<<10)
		for i := 0; i < 10; i++ {
			if err := fr.WriteData(sid, i == 9, chunk); err != nil {
				t.Fatalf("write data %d: %v", i, err)
			}
		}

		body := resp.Body.(transportResponseBody)
		deadline := time.Now().Add(time.Second)
		for cc.LiveStreams() != 0 || body.cs.bufPipe.Len() < 300<<10 {
			if time.Now().After(deadline) {
				t.Fatalf("live=%d buffered=%d", cc.LiveStreams(), body.cs.bufPipe.Len())
			}
			time.Sleep(5 * time.Millisecond)
		}

		sw.stall.Store(true)
		_ = resp.Body.Close()

		if !cc.State().Closed {
			t.Fatal("ClientConn stayed open after WriteByteTimeout in transportResponseBody.Close")
		}
		if cc.CanTakeNewRequest() {
			t.Fatal("ClientConn still accepts requests after WriteByteTimeout in Close")
		}
	})

	t.Run("processData_unknown_stream", func(t *testing.T) {
		cc, sw, fr, _ := startPair(t)
		resp, sid := openStream(t, cc, fr, true)
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()

		deadline := time.Now().Add(time.Second)
		for cc.LiveStreams() != 0 {
			if time.Now().After(deadline) {
				t.Fatal("stream did not clear before test")
			}
			time.Sleep(5 * time.Millisecond)
		}

		sw.stall.Store(true)
		// Send >= 256 KiB DATA for already-closed stream id (cs == nil branch in processData).
		chunk := make([]byte, 30<<10)
		for i := 0; i < 10; i++ {
			if err := fr.WriteData(sid, false, chunk); err != nil {
				break
			}
		}

		select {
		case <-cc.readerDone:
		case <-time.After(2 * time.Second):
			t.Fatal("readLoop did not exit after WriteByteTimeout in processData(cs==nil)")
		}
		if !cc.State().Closed {
			t.Fatal("ClientConn not closed after processData(cs==nil) flush error")
		}
	})

	t.Run("processData_active_stream_padding", func(t *testing.T) {
		cc, sw, fr, _ := startPair(t)
		_, sid := openStream(t, cc, fr, false)

		sw.stall.Store(true)
		// Refunded padding across frames reaches 256 KiB and triggers processData WINDOW_UPDATE flush.
		pad := make([]byte, 255)
		payload := []byte{1}
		for i := 0; i < 1100; i++ {
			if err := fr.WriteDataPadded(sid, false, payload, pad); err != nil {
				break
			}
		}

		select {
		case <-cc.readerDone:
		case <-time.After(2 * time.Second):
			t.Fatal("readLoop did not exit after WriteByteTimeout in processData(cs!=nil)")
		}
		if !cc.State().Closed {
			t.Fatal("ClientConn not closed after processData(cs!=nil) flush error")
		}
	})

	t.Run("processSettings_ack", func(t *testing.T) {
		cc, sw, fr, _ := startPair(t)
		sw.stall.Store(true)

		if err := fr.WriteSettings(Setting{ID: SettingMaxConcurrentStreams, Val: 128}); err != nil {
			t.Fatalf("write settings: %v", err)
		}

		select {
		case <-cc.readerDone:
		case <-time.After(2 * time.Second):
			t.Fatal("readLoop did not exit after WriteByteTimeout in processSettings")
		}
		if !cc.State().Closed {
			t.Fatal("ClientConn not closed after processSettings flush error")
		}
	})

	t.Run("Ping_write_timeout", func(t *testing.T) {
		cc, sw, _, _ := startPair(t)
		sw.stall.Store(true)

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := cc.Ping(ctx); err == nil {
			t.Fatal("Ping unexpectedly succeeded under WriteByteTimeout")
		}
		if !cc.State().Closed {
			t.Fatal("ClientConn stayed open after WriteByteTimeout in Ping")
		}
	})
}

type resetUnackedSpyConn struct {
	net.Conn
	unacked atomic.Bool
	resets  atomic.Int32
}

func (c *resetUnackedSpyConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.unacked.Store(true)
	}
	return n, err
}

func (c *resetUnackedSpyConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.unacked.Store(false)
	}
	return n, err
}

func (c *resetUnackedSpyConn) ResetUnacked() {
	c.unacked.Store(false)
	c.resets.Add(1)
}

// TestIdleControlFramesResetUnacked verifies that idle control-frame flushes
// (SETTINGS ACK, PING ACK, unread Close WINDOW_UPDATE, closed-stream DATA
// WINDOW_UPDATE) immediately call ResetUnacked so idle wakeups stay at zero.
func TestIdleControlFramesResetUnacked(t *testing.T) {
	c1, c2 := tcpConnPair(t)
	spy := &resetUnackedSpyConn{Conn: c1}
	tr := &Transport{MaxReadFrameSize: 32 << 10}

	ccCh := make(chan *ClientConn, 1)
	errCh := make(chan error, 1)
	go func() {
		cc, err := tr.NewClientConn(spy)
		if err != nil {
			errCh <- err
			return
		}
		ccCh <- cc
	}()
	fr := readClientPreface(t, c2)
	var cc *ClientConn
	select {
	case cc = <-ccCh:
	case err := <-errCh:
		t.Fatalf("NewClientConn: %v", err)
	}
	defer cc.Close()

	waitUnackedCleared := func(label string) {
		t.Helper()
		deadline := time.Now().Add(500 * time.Millisecond)
		for spy.unacked.Load() {
			if time.Now().After(deadline) {
				t.Fatalf("%s: unacked stayed armed after idle control-frame flush", label)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}

	// 1) Initial SETTINGS ACK while idle.
	readUntilFrame(t, fr, func(sf *SettingsFrame) bool { return sf.IsAck() })
	waitUnackedCleared("initial SETTINGS ACK")

	// 2) Subsequent unsolicited SETTINGS while idle.
	if err := fr.WriteSettings(Setting{ID: SettingMaxConcurrentStreams, Val: 200}); err != nil {
		t.Fatal(err)
	}
	readUntilFrame(t, fr, func(sf *SettingsFrame) bool { return sf.IsAck() })
	waitUnackedCleared("unsolicited SETTINGS ACK")

	// 3) Unsolicited PING while idle.
	payload := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	if err := fr.WritePing(false, payload); err != nil {
		t.Fatal(err)
	}
	readUntilFrame(t, fr, func(pf *PingFrame) bool { return pf.IsAck() && pf.Data == payload })
	waitUnackedCleared("unsolicited PING ACK")

	// 4) transportResponseBody.Close flushing >256 KiB unread WINDOW_UPDATE after forgetStreamID.
	respCh := make(chan *http.Response, 1)
	go func() {
		req := &http.Request{
			Method: http.MethodGet,
			URL:    &url.URL{Scheme: "https", Host: "localhost", Path: "/"},
			Header: make(http.Header),
		}
		resp, err := cc.RoundTrip(req)
		if err == nil {
			respCh <- resp
		}
	}()
	hf := readUntilFrame(t, fr, func(*HeadersFrame) bool { return true })
	if err := fr.WriteHeaders(HeadersFrameParam{
		StreamID:      hf.StreamID,
		BlockFragment: encodeStatus200Headers(),
		EndHeaders:    true,
	}); err != nil {
		t.Fatal(err)
	}
	resp := <-respCh
	chunk := make([]byte, 30<<10)
	for i := 0; i < 10; i++ {
		if err := fr.WriteData(hf.StreamID, i == 9, chunk); err != nil {
			t.Fatal(err)
		}
	}
	body := resp.Body.(transportResponseBody)
	deadline := time.Now().Add(time.Second)
	for cc.LiveStreams() != 0 || body.cs.bufPipe.Len() < 300<<10 {
		if time.Now().After(deadline) {
			t.Fatalf("live=%d buffered=%d", cc.LiveStreams(), body.cs.bufPipe.Len())
		}
		time.Sleep(5 * time.Millisecond)
	}
	_ = resp.Body.Close()
	readUntilFrame(t, fr, func(wf *WindowUpdateFrame) bool { return wf.StreamID == 0 })
	waitUnackedCleared("unread Close WINDOW_UPDATE")

	// 5) Late DATA on closed stream (processData cs == nil) flushing >256 KiB WINDOW_UPDATE while idle.
	for i := 0; i < 10; i++ {
		if err := fr.WriteData(hf.StreamID, false, chunk); err != nil {
			t.Fatal(err)
		}
	}
	readUntilFrame(t, fr, func(wf *WindowUpdateFrame) bool { return wf.StreamID == 0 })
	waitUnackedCleared("closed-stream DATA WINDOW_UPDATE")
}

type markDeadPool struct {
	calls atomic.Int32
	ch    chan struct{}
	once  sync.Once
}

func (p *markDeadPool) GetClientConn(req *http.Request, addr string) (*ClientConn, error) {
	return nil, ErrNoCachedConn
}

func (p *markDeadPool) MarkDead(*ClientConn) {
	p.calls.Add(1)
	p.once.Do(func() { close(p.ch) })
}

// TestMarkReusedPreventsUnusedWaitTimer verifies that calling MarkReused at ClientConn
// creation prevents readLoop.cleanup from arming a 5 s unusedWaitTime AfterFunc timer when
// closed before the first RoundTrip (and stops the timer if cleanup raced ahead).
func TestMarkReusedPreventsUnusedWaitTimer(t *testing.T) {
	t.Run("mark_before_close", func(t *testing.T) {
		c1, c2 := tcpConnPair(t)
		pool := &markDeadPool{ch: make(chan struct{})}
		tr := &Transport{ConnPool: pool}

		ccCh := make(chan *ClientConn, 1)
		errCh := make(chan error, 1)
		go func() {
			cc, err := tr.NewClientConn(c1)
			if err != nil {
				errCh <- err
				return
			}
			ccCh <- cc
		}()
		_ = readClientPreface(t, c2)
		var cc *ClientConn
		select {
		case cc = <-ccCh:
		case err := <-errCh:
			t.Fatal(err)
		}

		cc.MarkReused()
		_ = c2.Close()

		select {
		case <-cc.readerDone:
		case <-time.After(time.Second):
			t.Fatal("readLoop did not finish after peer close")
		}
		select {
		case <-pool.ch:
		case <-time.After(200 * time.Millisecond):
			t.Fatal("MarkDead was delayed instead of running immediately")
		}
		cc.mu.Lock()
		timer := cc.idleTimer
		cc.mu.Unlock()
		if timer != nil {
			t.Fatal("unusedWaitTime idleTimer was armed despite MarkReused")
		}
	})

	t.Run("mark_after_immediate_close_stops_timer", func(t *testing.T) {
		c1, c2 := tcpConnPair(t)
		pool := &markDeadPool{ch: make(chan struct{})}
		tr := &Transport{ConnPool: pool}

		ccCh := make(chan *ClientConn, 1)
		errCh := make(chan error, 1)
		go func() {
			cc, err := tr.NewClientConn(c1)
			if err != nil {
				errCh <- err
				return
			}
			ccCh <- cc
		}()
		_ = readClientPreface(t, c2)
		var cc *ClientConn
		select {
		case cc = <-ccCh:
		case err := <-errCh:
			t.Fatal(err)
		}

		// Close before MarkReused to exercise the race where cleanup armed the 5 s timer.
		_ = c2.Close()
		select {
		case <-cc.readerDone:
		case <-time.After(time.Second):
			t.Fatal("readLoop did not finish")
		}
		cc.MarkReused()
		cc.mu.Lock()
		timer := cc.idleTimer
		cc.mu.Unlock()
		if timer != nil && timer.Stop() {
			t.Fatal("unusedWaitTime timer was still running after MarkReused")
		}
	})
}

// TestLiveStreamsExcludesPendingResets verifies that cancelling a stream without
// a peer PING ACK increments pendingResets (included in State().StreamsActive for
// concurrency limits) while LiveStreams() drops to 0.
func TestLiveStreamsExcludesPendingResets(t *testing.T) {
	c1, c2 := tcpConnPair(t)
	tr := &Transport{MaxReadFrameSize: 32 << 10}

	ccCh := make(chan *ClientConn, 1)
	errCh := make(chan error, 1)
	go func() {
		cc, err := tr.NewClientConn(c1)
		if err != nil {
			errCh <- err
			return
		}
		ccCh <- cc
	}()
	fr := readClientPreface(t, c2)
	var cc *ClientConn
	select {
	case cc = <-ccCh:
	case err := <-errCh:
		t.Fatal(err)
	}
	defer cc.Close()
	readUntilFrame(t, fr, func(sf *SettingsFrame) bool { return sf.IsAck() })

	ctx, cancel := context.WithCancel(context.Background())
	rtDone := make(chan error, 1)
	go func() {
		req := &http.Request{
			Method: http.MethodConnect,
			URL:    &url.URL{Scheme: "https", Host: "localhost"},
			Header: make(http.Header),
		}
		_, err := cc.RoundTrip(req.WithContext(ctx))
		rtDone <- err
	}()

	// Wait for client HEADERS, then cancel without replying to PING so pendingResets stays 1.
	readUntilFrame(t, fr, func(*HeadersFrame) bool { return true })
	cancel()
	if err := <-rtDone; err == nil {
		t.Fatal("expected canceled RoundTrip error")
	}

	readUntilFrame(t, fr, func(*RSTStreamFrame) bool { return true })
	readUntilFrame(t, fr, func(pf *PingFrame) bool { return !pf.IsAck() })

	deadline := time.Now().Add(time.Second)
	for cc.LiveStreams() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("LiveStreams() = %d, want 0", cc.LiveStreams())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if active := cc.State().StreamsActive; active != 1 {
		t.Fatalf("State().StreamsActive = %d, want 1 (pendingResets must stay counted for concurrency)", active)
	}
	if live := cc.LiveStreams(); live != 0 {
		t.Fatalf("LiveStreams() = %d, want 0", live)
	}
}
