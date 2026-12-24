package http2

import (
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
)

func TestInflowMinRefreshBatchingAndSmallWindow(t *testing.T) {
	t.Run("4MiB_batches_to_256KiB", func(t *testing.T) {
		var f inflow
		f.initWithMinRefresh(transportDefaultStreamFlow, transportInflowMinRefresh)
		const chunk = 32 << 10
		for i := 0; i < 7; i++ {
			if !f.take(chunk) {
				t.Fatalf("step %d: take failed", i)
			}
			if got := f.add(chunk); got != 0 {
				t.Fatalf("step %d: got early refresh %d, want 0", i, got)
			}
			// Zero-byte refund calls (e.g. processData with no padding) must not flush early.
			if got := f.add(0); got != 0 {
				t.Fatalf("step %d: add(0) flushed early %d, want 0", i, got)
			}
		}
		if !f.take(chunk) {
			t.Fatal("step 7: take failed")
		}
		if got := f.add(chunk); got != transportInflowMinRefresh {
			t.Fatalf("step 7: got refresh %d, want %d", got, transportInflowMinRefresh)
		}
		if f.avail != transportDefaultStreamFlow || f.unsent != 0 {
			t.Fatalf("after refresh: avail=%d unsent=%d, want %d/0", f.avail, f.unsent, transportDefaultStreamFlow)
		}
	})

	t.Run("small_window_refreshes_at_half", func(t *testing.T) {
		var f inflow
		f.initWithMinRefresh(initialWindowSize, transportInflowMinRefresh) // 65535 < 256 KiB
		const half = 32 << 10                                              // 32768 > 65535-32768 (32767)
		if !f.take(half) {
			t.Fatal("take failed")
		}
		if got := f.add(half); got != half {
			t.Fatalf("got refresh %d, want %d (must not stall small windows)", got, half)
		}
		if f.avail != initialWindowSize || f.unsent != 0 {
			t.Fatalf("after refresh: avail=%d unsent=%d", f.avail, f.unsent)
		}
	})

	t.Run("default_init_preserves_4KiB", func(t *testing.T) {
		var f inflow
		f.init(1 << 20)
		if !f.take(inflowMinRefresh) {
			t.Fatal("take failed")
		}
		if got := f.add(inflowMinRefresh); got != inflowMinRefresh {
			t.Fatalf("got refresh %d, want %d", got, inflowMinRefresh)
		}
	})
}

type windowUpdateCountingConn struct {
	net.Conn
	tap *io.PipeWriter
}

func (c *windowUpdateCountingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		_, _ = c.tap.Write(p[:n])
	}
	return n, err
}

func (c *windowUpdateCountingConn) Close() error {
	_ = c.tap.Close()
	return c.Conn.Close()
}

func TestTransportInflowWindowUpdateReduction(t *testing.T) {
	const totalBytes = 2 << 20 // 2 MiB

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	srv := &Server{MaxReadFrameSize: 32 << 10}
	var srvWg sync.WaitGroup
	srvWg.Add(1)
	go func() {
		defer srvWg.Done()
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		srv.ServeConn(c, &ServeConnOpts{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
				chunk := make([]byte, 32<<10)
				for rem := totalBytes; rem > 0; {
					n := len(chunk)
					if n > rem {
						n = rem
					}
					written, err := w.Write(chunk[:n])
					rem -= written
					if err != nil {
						return
					}
				}
			}),
		})
	}()

	rawConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	pr, pw := io.Pipe()
	var windowUpdates atomic.Int32
	var tapWg sync.WaitGroup
	tapWg.Add(1)
	go func() {
		defer tapWg.Done()
		defer pr.Close()
		preface := make([]byte, len(ClientPreface))
		if _, err := io.ReadFull(pr, preface); err != nil {
			return
		}
		fr := NewFramer(io.Discard, pr)
		for {
			f, err := fr.ReadFrame()
			if err != nil {
				return
			}
			if _, ok := f.(*WindowUpdateFrame); ok {
				windowUpdates.Add(1)
			}
		}
	}()

	tr := &Transport{MaxReadFrameSize: 32 << 10}
	cc, err := tr.NewClientConn(&windowUpdateCountingConn{Conn: rawConn, tap: pw})
	if err != nil {
		t.Fatal(err)
	}

	req := &http.Request{
		Method: http.MethodGet,
		URL:    &url.URL{Scheme: "https", Host: "localhost", Path: "/"},
		Header: make(http.Header),
	}
	resp, err := cc.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4<<10)
	var got int
	for {
		n, err := resp.Body.Read(buf)
		got += n
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	_ = resp.Body.Close()
	_ = cc.Close()
	tapWg.Wait()
	srvWg.Wait()

	if got != totalBytes {
		t.Fatalf("downloaded %d bytes, want %d", got, totalBytes)
	}
	// Initial conn WINDOW_UPDATE (1) + 2 MiB / 256 KiB * 2 frames (conn + stream) = 17.
	// With 4 KiB threshold this would be ~1025 frames.
	if wu := windowUpdates.Load(); wu > 24 {
		t.Fatalf("WINDOW_UPDATE frames = %d, want <= 24", wu)
	}
}
