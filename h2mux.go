package mux

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sync"
	"time"

	"github.com/metacubex/sing/common/atomic"
	"github.com/metacubex/sing/common/buf"
	"github.com/metacubex/sing/common/bufio"
	E "github.com/metacubex/sing/common/exceptions"
	N "github.com/metacubex/sing/common/network"

	"github.com/metacubex/sing-mux/http2"
)

const (
	idleTimeout             = 30 * time.Second
	defaultPingTimeout      = 7 * time.Second  // ducker (D-687): faster dead-link cut than http2 default 15 s
	defaultWriteByteTimeout = 10 * time.Second // ducker (D-687): bound wmu stalls on zero write progress
)

var _ abstractSession = (*h2MuxServerSession)(nil)

type h2MuxServerSession struct {
	server  http2.Server
	active  atomic.Int32
	conn    net.Conn
	inbound chan net.Conn
	done    chan struct{}
}

func newH2MuxServer(conn net.Conn) *h2MuxServerSession {
	session := &h2MuxServerSession{
		conn:    conn,
		inbound: make(chan net.Conn),
		done:    make(chan struct{}),
		server: http2.Server{
			IdleTimeout:      idleTimeout,
			MaxReadFrameSize: buf.BufferSize,
		},
	}
	go func() {
		session.server.ServeConn(conn, &http2.ServeConnOpts{
			Handler: session,
		})
		_ = session.Close()
	}()
	return session
}

func (s *h2MuxServerSession) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	s.active.Add(1)
	defer s.active.Add(-1)
	writer.WriteHeader(http.StatusOK)
	conn := newHTTP2Wrapper(newHTTPConn(request.Body, writer), writer.(http.Flusher))
	select {
	case s.inbound <- conn:
	case <-s.done:
		_ = conn.Close()
		return
	}
	select {
	case <-conn.done:
	case <-s.done:
		_ = conn.Close()
	}
}

func (s *h2MuxServerSession) Open(tcpTimeout time.Duration) (net.Conn, error) {
	return nil, os.ErrInvalid
}

func (s *h2MuxServerSession) Accept() (net.Conn, error) {
	select {
	case conn := <-s.inbound:
		return conn, nil
	case <-s.done:
		return nil, os.ErrClosed
	}
}

func (s *h2MuxServerSession) NumStreams() int {
	return int(s.active.Load())
}

func (s *h2MuxServerSession) Close() error {
	select {
	case <-s.done:
	default:
		close(s.done)
	}
	return s.conn.Close()
}

func (s *h2MuxServerSession) IsClosed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func (s *h2MuxServerSession) CanTakeNewRequest() bool {
	return false
}

type h2MuxConnWrapper struct {
	N.ExtendedConn
	flusher http.Flusher
	access  sync.Mutex
	closed  bool
	done    chan struct{}
}

func newHTTP2Wrapper(conn net.Conn, flusher http.Flusher) *h2MuxConnWrapper {
	return &h2MuxConnWrapper{
		ExtendedConn: bufio.NewExtendedConn(conn),
		flusher:      flusher,
		done:         make(chan struct{}),
	}
}

func (w *h2MuxConnWrapper) Write(p []byte) (n int, err error) {
	w.access.Lock()
	defer w.access.Unlock()
	if w.closed {
		return 0, net.ErrClosed
	}
	n, err = w.ExtendedConn.Write(p)
	if err == nil {
		w.flusher.Flush()
	}
	return
}

func (w *h2MuxConnWrapper) WriteBuffer(buffer *buf.Buffer) error {
	w.access.Lock()
	defer w.access.Unlock()
	if w.closed {
		return net.ErrClosed
	}
	err := w.ExtendedConn.WriteBuffer(buffer)
	if err == nil {
		w.flusher.Flush()
	}
	return err
}

func (w *h2MuxConnWrapper) Close() error {
	w.access.Lock()
	select {
	case <-w.done:
	default:
		close(w.done)
	}
	w.closed = true
	w.access.Unlock()
	return w.ExtendedConn.Close()
}

func (w *h2MuxConnWrapper) Upstream() any {
	return w.ExtendedConn
}

var _ abstractSession = (*h2MuxClientSession)(nil)

type h2MuxClientSession struct {
	transport  *http2.Transport
	clientConn *http2.ClientConn
	access     sync.RWMutex
	closed     bool
	onStall    func() // ducker: поток не дождался ответа сервера (health.go)
}

func newH2MuxClient(conn net.Conn, pingTimeout, writeByteTimeout time.Duration) (*h2MuxClientSession, error) {
	if pingTimeout <= 0 {
		pingTimeout = defaultPingTimeout
	}
	if writeByteTimeout <= 0 {
		writeByteTimeout = defaultWriteByteTimeout
	}
	session := &h2MuxClientSession{
		transport: &http2.Transport{
			ReadIdleTimeout:  idleTimeout,
			PingTimeout:      pingTimeout,
			WriteByteTimeout: writeByteTimeout,
			MaxReadFrameSize: buf.BufferSize,
		},
	}
	session.transport.ConnPool = session
	clientConn, err := session.transport.NewClientConn(conn)
	if err != nil {
		return nil, err
	}
	// ducker (D-687): MarkDead is a no-op for h2mux; mark used at creation so closing
	// before the first RoundTrip does not retain clientConn in a 5 s unusedWaitTime timer.
	clientConn.MarkReused()
	session.clientConn = clientConn
	return session, nil
}

func (s *h2MuxClientSession) GetClientConn(req *http.Request, addr string) (*http2.ClientConn, error) {
	return s.clientConn, nil
}

func (s *h2MuxClientSession) MarkDead(conn *http2.ClientConn) {
	// ducker (D-687): do not force-close on MarkDead. http2 calls MarkDead inside
	// processGoAway before setGoAway; closing here would abort active streams that
	// should drain gracefully. ClientConn closes itself on error/EOF/drain-complete.
}

func (s *h2MuxClientSession) Open(tcpTimeout time.Duration) (net.Conn, error) {
	// ducker (D-687): fail fast when the session is already closed or draining (GOAWAY)
	// so Client.openStream retries immediately on a fresh session without spawning goroutines.
	if !s.CanTakeNewRequest() {
		return nil, net.ErrClosed
	}
	pipeInReader, pipeInWriter := io.Pipe()
	request := &http.Request{
		Method: http.MethodConnect,
		Body:   pipeInReader,
		Header: make(http.Header),
		URL:    &url.URL{Scheme: "https", Host: "localhost"},
	}
	connCtx, cancel := context.WithCancel(context.Background())
	request = request.WithContext(connCtx)
	conn := newLateHTTPConn(pipeInWriter, cancel)
	requestDone := make(chan struct{})
	go func() {
		timer := time.NewTimer(tcpTimeout)
		defer timer.Stop()
		select {
		case <-requestDone:
			return
		case <-connCtx.Done():
			return
		case <-timer.C:
			select {
			case <-requestDone:
				return
			case <-connCtx.Done():
				return
			default:
			}
			// ducker: сервер отвечает на открытие потока сразу; молчит — проверяем канал.
			// Quarantine before cancel() so an immediate retry after Read wakes up skips this session (D-687).
			if s.onStall != nil {
				s.onStall()
			}
			cancel()
		}
	}()
	go func() {
		// ducker (D-687): call ClientConn.RoundTrip directly instead of Transport.RoundTrip
		// so an unusable ClientConn fails immediately instead of retrying in a 5 s backoff loop.
		response, err := s.clientConn.RoundTrip(request)
		close(requestDone)
		if err != nil {
			cancel()
			conn.setup(nil, err)
		} else if response.StatusCode != 200 {
			cancel()
			response.Body.Close()
			conn.setup(nil, E.New("unexpected status: ", response.StatusCode, " ", response.Status))
		} else {
			conn.setup(response.Body, nil)
		}
	}()
	return conn, nil
}

func (s *h2MuxClientSession) Accept() (net.Conn, error) {
	return nil, os.ErrInvalid
}

// ducker: HTTP/2 PING для проверки канала (health.go).
func (s *h2MuxClientSession) ping(ctx context.Context) error {
	return s.clientConn.Ping(ctx)
}

func (s *h2MuxClientSession) NumStreams() int {
	return s.clientConn.State().StreamsActive
}

// ducker (D-687): liveStreams excludes pendingResets so health checks close an
// empty dead session immediately instead of waiting condemnAfter.
func (s *h2MuxClientSession) liveStreams() int {
	return s.clientConn.LiveStreams()
}

func (s *h2MuxClientSession) Close() error {
	s.access.Lock()
	if s.closed {
		s.access.Unlock()
		return os.ErrClosed
	}
	s.closed = true
	s.access.Unlock()
	return s.clientConn.Close()
}

func (s *h2MuxClientSession) IsClosed() bool {
	s.access.RLock()
	closed := s.closed
	s.access.RUnlock()
	if closed {
		return true
	}
	state := s.clientConn.State()
	if state.Closed {
		return true
	}
	// ducker (D-687): keep a GOAWAY-draining session open while active streams remain;
	// CanTakeNewRequest() already excludes it from new streams.
	return state.Closing && state.StreamsActive == 0
}

func (s *h2MuxClientSession) CanTakeNewRequest() bool {
	if s.IsClosed() {
		return false
	}
	return s.clientConn.CanTakeNewRequest()
}
