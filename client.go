package mux

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/sing/common"
	"github.com/metacubex/sing/common/bufio"
	E "github.com/metacubex/sing/common/exceptions"
	"github.com/metacubex/sing/common/logger"
	M "github.com/metacubex/sing/common/metadata"
	N "github.com/metacubex/sing/common/network"
	"github.com/metacubex/sing/common/x/list"
	"github.com/metacubex/yamux"
)

type Client struct {
	dialer         N.Dialer
	logger         logger.Logger
	protocol       byte
	maxConnections int
	minStreams     int
	maxStreams     int
	padding        bool
	tcpTimeout     time.Duration
	access         sync.Mutex
	connections    list.List[abstractSession]
	generation     uint64    // ducker (D-687): incremented on Reset/Close to discard stale dials
	dialing        *dialCall // ducker (D-687): coalesced in-flight dial for current generation
	closed         bool      // ducker (D-687): set by Close so concurrent dials cannot leak after unregister
	brutal         BrutalOptions
	srtt           atomic.Int64 // ducker: сглаженная задержка до сервера по пингам, нс (health.go)
	health         healthConfig // ducker: пороги проверки сессий (health.go)
	// ducker: Options.OnStreamRefused
	onRefused func(message string)
}

type Options struct {
	Dialer         N.Dialer
	Logger         logger.Logger
	Protocol       string
	MaxConnections int
	MinStreams     int
	MaxStreams     int
	Padding        bool
	TCPTimeout     time.Duration
	Brutal         BrutalOptions
	// ducker: called with the server's message when it refuses a stream, typically because it
	// could not reach the destination (D-336). The refusal still reaches the reader as an error.
	OnStreamRefused func(message string)
}

type BrutalOptions struct {
	Enabled    bool
	SendBPS    uint64
	ReceiveBPS uint64
}

func NewClient(options Options) (*Client, error) {
	client := &Client{
		dialer:         options.Dialer,
		logger:         options.Logger,
		maxConnections: options.MaxConnections,
		minStreams:     options.MinStreams,
		maxStreams:     options.MaxStreams,
		padding:        options.Padding,
		tcpTimeout:     options.TCPTimeout,
		brutal:         options.Brutal,
		health:         defaultHealth, // ducker
		// ducker: D-336
		onRefused: options.OnStreamRefused,
	}
	if client.dialer == nil {
		client.dialer = N.SystemDialer
	}
	// ducker: health.go пишет в журнал, а mihomo передаёт логгер не всегда.
	if client.logger == nil {
		client.logger = logger.NOP()
	}
	if client.maxStreams == 0 && client.maxConnections == 0 {
		client.minStreams = 8
	}
	if client.tcpTimeout == 0 {
		client.tcpTimeout = 5 * time.Second
	}
	switch options.Protocol {
	case "", "h2mux":
		client.protocol = ProtocolH2Mux
	case "smux":
		client.protocol = ProtocolSmux
	case "yamux":
		client.protocol = ProtocolYAMux
	default:
		return nil, E.New("unknown protocol: " + options.Protocol)
	}
	register(client) // ducker: ResetAll и ProbeAll (health.go)
	return client, nil
}

func (c *Client) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	switch N.NetworkName(network) {
	case N.NetworkTCP:
		stream, err := c.openStream(ctx)
		if err != nil {
			return nil, err
		}
		conn := &clientConn{Conn: stream, destination: destination, onRefused: c.onRefused}
		// h2mux and yamux support half-close; expose CloseWrite so callers
		// send END_STREAM / FIN instead of falling back to a full close
		// (which is RST_STREAM on h2mux and drops in-flight data). smux v1
		// has no half-close, so its stream is deliberately left without one.
		if c.protocol == ProtocolH2Mux || c.protocol == ProtocolYAMux {
			return &clientConnWithCloseWrite{clientConn: conn}, nil
		}
		return conn, nil
	case N.NetworkUDP:
		stream, err := c.openStream(ctx)
		if err != nil {
			return nil, err
		}
		extendedConn := bufio.NewExtendedConn(stream)
		return &clientPacketConn{AbstractConn: extendedConn, conn: extendedConn, destination: destination, onRefused: c.onRefused}, nil
	default:
		return nil, E.Extend(N.ErrUnknownNetwork, network)
	}
}

func (c *Client) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	stream, err := c.openStream(ctx)
	if err != nil {
		return nil, err
	}
	extendedConn := bufio.NewExtendedConn(stream)
	return &clientPacketAddrConn{AbstractConn: extendedConn, conn: extendedConn, destination: destination, onRefused: c.onRefused}, nil
}

// ducker (D-687): shared state for a coalesced unlocked dial (singleflight per Client).
type dialCall struct {
	gen      uint64
	waiters  int
	finished bool
	cancel   context.CancelFunc
	done     chan struct{}
	session  abstractSession
	err      error
}

var errClientClosed = E.New("mux client closed")

func (c *Client) openStream(ctx context.Context) (net.Conn, error) {
	var (
		session abstractSession
		stream  net.Conn
		err     error
	)
	for attempts := 0; attempts < 2; attempts++ {
		session, err = c.offer(ctx)
		if err != nil {
			if err == errClientClosed || ctx.Err() != nil {
				break
			}
			continue
		}
		stream, err = session.Open(c.tcpTimeout)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			continue
		}
		break
	}
	if err != nil {
		return nil, err
	}
	if yamuxStream, ok := stream.(*yamux.Stream); ok {
		return &yamuxWrapStream{yamuxStream}, nil
	}
	if c.protocol == ProtocolH2Mux {
		return newWrapStreamCloseWrite(stream), nil
	}
	return &wrapStream{stream}, nil
}

// ducker: перед выдачей сессия, молчавшая дольше probeIdle, проверяется пингом (health.go).
// Проверка идёт без замка клиента. Не прошедшая сессия становится подозреваемой или
// закрывается, и выбор повторяется — пока не найдётся живая или не откроется новая.
func (c *Client) offer(ctx context.Context) (abstractSession, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		session, fresh, err := c.pick(ctx)
		if err == nil {
			c.probeOthers(session)
		}
		if err != nil || fresh {
			return session, err
		}
		checked, ok := session.(*checkedSession)
		if !ok || !checked.needsProbe() {
			return session, nil
		}
		alive, err := checked.verify(ctx)
		if err != nil {
			return nil, err
		}
		if alive {
			return session, nil
		}
	}
}

func closeSessions(sessions []abstractSession) {
	for _, s := range sessions {
		_ = s.Close()
	}
}

// pick — выбор сессии из апстримного offer, без проверки. fresh — сессия только что открыта.
func (c *Client) pick(ctx context.Context) (session abstractSession, fresh bool, err error) {
	if err = ctx.Err(); err != nil {
		return nil, false, err
	}
	c.access.Lock()
	if c.closed {
		c.access.Unlock()
		return nil, false, errClientClosed
	}

	var (
		sessions []abstractSession
		closed   []abstractSession
	)
	for element := c.connections.Front(); element != nil; {
		if element.Value.IsClosed() {
			closed = append(closed, element.Value)
			nextElement := element.Next()
			c.connections.Remove(element)
			element = nextElement
			continue
		}
		sessions = append(sessions, element.Value)
		element = element.Next()
	}

	var chosen abstractSession
	if c.brutal.Enabled {
		// ducker: brutal skips suspect and GOAWAY-draining sessions via CanTakeNewRequest.
		for _, candidate := range sessions {
			if candidate.CanTakeNewRequest() {
				chosen = candidate
				break
			}
		}
	} else {
		candidate := common.MinBy(common.Filter(sessions, abstractSession.CanTakeNewRequest), abstractSession.NumStreams)
		if candidate != nil {
			numStreams := candidate.NumStreams()
			if numStreams == 0 {
				chosen = candidate
			} else if c.maxConnections > 0 {
				if len(sessions) >= c.maxConnections || numStreams < c.minStreams {
					chosen = candidate
				}
			} else if c.maxStreams > 0 && numStreams < c.maxStreams {
				chosen = candidate
			}
		}
	}
	if chosen != nil {
		c.access.Unlock()
		closeSessions(closed)
		return chosen, false, nil
	}

	// ducker (D-687): dial outside c.access.Lock() and coalesce concurrent callers onto one
	// in-flight dial so Reset() never stalls and bursts do not trigger TLS handshake storms.
	call := c.startOrJoinDialLocked()
	c.access.Unlock()
	closeSessions(closed)

	select {
	case <-call.done:
		return call.session, call.err == nil, call.err
	case <-ctx.Done():
		c.access.Lock()
		call.waiters--
		if call.waiters == 0 && !call.finished {
			if c.dialing == call {
				c.dialing = nil
			}
			call.cancel()
		}
		c.access.Unlock()
		return nil, false, ctx.Err()
	}
}

func (c *Client) startOrJoinDialLocked() *dialCall {
	if c.dialing != nil {
		c.dialing.waiters++
		return c.dialing
	}
	dialCtx, dialCancel := context.WithTimeout(context.Background(), c.tcpTimeout)
	call := &dialCall{
		gen:     c.generation,
		waiters: 1,
		cancel:  dialCancel,
		done:    make(chan struct{}),
	}
	c.dialing = call
	go c.runDial(dialCtx, call)
	return call
}

func (c *Client) runDial(dialCtx context.Context, call *dialCall) {
	defer call.cancel()
	session, err := c.dialSession(dialCtx)

	c.access.Lock()
	call.finished = true
	if c.dialing == call {
		c.dialing = nil
	}
	discard := err == nil && (c.closed || c.generation != call.gen || call.waiters == 0)
	if err == nil && !discard {
		c.connections.PushBack(session)
		call.session = session
	} else if discard {
		if c.closed {
			call.err = errClientClosed
		} else if dialCtx.Err() != nil {
			call.err = dialCtx.Err()
		} else {
			call.err = context.Canceled
		}
	} else {
		call.err = err
	}
	close(call.done)
	c.access.Unlock()

	if discard {
		_ = session.Close()
	}
}

func (c *Client) dialSession(ctx context.Context) (abstractSession, error) {
	conn, err := c.dialer.DialContext(ctx, N.NetworkTCP, Destination)
	if err != nil {
		if conn != nil {
			_ = conn.Close()
		}
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	var version byte
	if c.padding {
		version = Version1
	} else {
		version = Version0
	}
	conn = newProtocolConn(conn, Request{
		Version:  version,
		Protocol: c.protocol,
		Padding:  c.padding,
	})
	if c.padding {
		conn = newPaddingConn(conn)
	}
	// ducker: запоминаем, когда из канала последний раз что-то пришло, и отслеживаем
	// запись без ответа для активного обрыва Wi-Fi (health.go, D-687).
	activity := newActivityConn(conn, c.health.unackedTimeout)
	conn = activity
	rawSession, err := newClientSession(conn, c.protocol, c.health)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	session := newCheckedSession(rawSession, activity, c)
	if c.brutal.Enabled {
		closed := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			defer close(closed)
			_ = session.Close()
		})
		err = c.brutalExchange(ctx, conn, session)
		if !stop() {
			<-closed
			if err == nil {
				err = ctx.Err()
			}
		}
		if err != nil {
			_ = session.Close()
			_ = conn.Close()
			return nil, E.Cause(err, "brutal exchange")
		}
	}
	return session, nil
}

func (c *Client) brutalExchange(ctx context.Context, sessionConn net.Conn, session abstractSession) error {
	stream, err := session.Open(c.tcpTimeout)
	if err != nil {
		return err
	}
	conn := &clientConn{Conn: &wrapStream{stream}, destination: M.Socksaddr{Fqdn: BrutalExchangeDomain}}
	err = WriteBrutalRequest(conn, c.brutal.ReceiveBPS)
	if err != nil {
		return err
	}
	serverReceiveBPS, err := ReadBrutalResponse(conn)
	if err != nil {
		return err
	}
	conn.Close()
	sendBPS := c.brutal.SendBPS
	if serverReceiveBPS < sendBPS {
		sendBPS = serverReceiveBPS
	}
	clientBrutalErr := SetBrutalOptions(sessionConn, sendBPS)
	if clientBrutalErr != nil {
		c.logger.Debug(E.Cause(clientBrutalErr, "failed to enable TCP Brutal at client"))
	}
	return nil
}

func (c *Client) reset(closing bool) {
	c.access.Lock()
	if closing {
		c.closed = true
	}
	c.generation++
	if c.dialing != nil {
		c.dialing.cancel()
		c.dialing = nil
	}
	sessions := c.connections.Array()
	c.connections.Init()
	c.access.Unlock()

	closeSessions(sessions)
}

func (c *Client) Reset() {
	c.reset(false)
}

func (c *Client) Close() error {
	unregister(c) // ducker: health.go
	c.reset(true)
	return nil
}
