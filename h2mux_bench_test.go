package mux

import (
	"context"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/metacubex/sing-mux/http2"
	"github.com/metacubex/sing/common/logger"
	M "github.com/metacubex/sing/common/metadata"
	N "github.com/metacubex/sing/common/network"
)

type benchDialer struct {
	addr  string
	dials atomic.Int32
}

func (d *benchDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	d.dials.Add(1)
	return (&net.Dialer{}).DialContext(ctx, "tcp", d.addr)
}

func (d *benchDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, os.ErrInvalid
}

func startBenchServer(tb testing.TB) net.Listener {
	tb.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	service, err := NewService(ServiceOptions{
		NewStreamContext: func(ctx context.Context, conn net.Conn) context.Context { return ctx },
		Logger:           logger.NOP(),
		Handler:          echoHandler{},
	})
	if err != nil {
		tb.Fatal(err)
	}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go service.NewConnection(context.Background(), conn, M.Metadata{})
		}
	}()
	tb.Cleanup(func() { _ = listener.Close() })
	return listener
}

func runLoopbackEcho(tb testing.TB, client *Client, streams int, totalBytes int64) {
	tb.Helper()
	perStream := totalBytes / int64(streams)
	payload := make([]byte, 32<<10)
	for i := range payload {
		payload[i] = byte(i)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, streams)
	for i := 0; i < streams; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
			if err != nil {
				errCh <- err
				return
			}
			defer conn.Close()

			writeErr := make(chan error, 1)
			go func() {
				rem := perStream
				for rem > 0 {
					chunk := payload
					if int64(len(chunk)) > rem {
						chunk = chunk[:rem]
					}
					n, err := conn.Write(chunk)
					rem -= int64(n)
					if err != nil {
						writeErr <- err
						return
					}
				}
				writeErr <- N.CloseWrite(conn)
			}()

			n, err := io.Copy(io.Discard, conn)
			if err != nil {
				errCh <- err
				return
			}
			if n != perStream {
				errCh <- io.ErrUnexpectedEOF
				return
			}
			if err := <-writeErr; err != nil {
				errCh <- err
				return
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			tb.Fatal(err)
		}
	}
}

func benchmarkH2MuxLoopback(b *testing.B, streams int) {
	const totalBytes = 32 << 20 // 32 MiB round-trip echo per op
	listener := startBenchServer(b)
	dialer := &benchDialer{addr: listener.Addr().String()}
	client, err := NewClient(Options{
		Dialer:         dialer,
		Logger:         logger.NOP(),
		Protocol:       "h2mux",
		MaxConnections: 1,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = client.Close() })

	// Warm up the single h2mux session before timing.
	runLoopbackEcho(b, client, 1, 64<<10)
	if got := dialer.dials.Load(); got != 1 {
		b.Fatalf("warmup dials = %d, want 1", got)
	}

	b.SetBytes(totalBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runLoopbackEcho(b, client, streams, totalBytes)
	}
	b.StopTimer()

	if got := dialer.dials.Load(); got != 1 {
		b.Fatalf("dials = %d, want 1", got)
	}
}

func BenchmarkH2MuxLoopback1Stream(b *testing.B) {
	benchmarkH2MuxLoopback(b, 1)
}

func BenchmarkH2MuxLoopback8Streams(b *testing.B) {
	benchmarkH2MuxLoopback(b, 8)
}

type pingCountingDialer struct {
	addr   string
	dials  atomic.Int32
	pings  atomic.Int32
	doneWg sync.WaitGroup
}

func (d *pingCountingDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	d.dials.Add(1)
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", d.addr)
	if err != nil {
		return nil, err
	}
	pr, pw := io.Pipe()
	d.doneWg.Add(1)
	go func() {
		defer d.doneWg.Done()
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
				d.pings.Add(1)
			}
		}
	}()
	return &tapWriteConn{Conn: raw, tap: pw}, nil
}

func (d *pingCountingDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, os.ErrInvalid
}

type tapWriteConn struct {
	net.Conn
	tap *io.PipeWriter
}

func (c *tapWriteConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		_, _ = c.tap.Write(p[:n])
	}
	return n, err
}

func (c *tapWriteConn) Close() error {
	_ = c.tap.Close()
	return c.Conn.Close()
}

func TestH2MuxLoopbackSingleDialNoExtraPings(t *testing.T) {
	for _, tc := range []struct {
		name    string
		streams int
		bytes   int64
	}{
		{"1stream_4MiB", 1, 4 << 20},
		{"8streams_4MiB", 8, 4 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener := startBenchServer(t)
			dialer := &pingCountingDialer{addr: listener.Addr().String()}
			client, err := NewClient(Options{
				Dialer:         dialer,
				Logger:         logger.NOP(),
				Protocol:       "h2mux",
				MaxConnections: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			runLoopbackEcho(t, client, tc.streams, tc.bytes)
			_ = client.Close()
			dialer.doneWg.Wait()

			if got := dialer.dials.Load(); got != 1 {
				t.Fatalf("dials = %d, want 1", got)
			}
			if got := dialer.pings.Load(); got != 0 {
				t.Fatalf("client PING frames = %d, want 0", got)
			}
		})
	}
}
