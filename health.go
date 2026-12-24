package mux

// ducker: проверка сессий мультиплекса (D-105). Всё своё — в этом файле; в остальных
// файлах правки помечены комментарием `ducker:`.
//
// Что лечим. Мультиплекс держит одно TCP-соединение до сервера и пускает по нему потоки.
// Если соединение умерло молча — оператор забыл его в NAT, пока телефон спал, или
// оболочка телефона заморозила приложение, — клиент об этом не знает. Новый поток h2mux
// открывается «в долг» и ждёт ответа сервера 5 секунд, потом приложение получает ошибку,
// переподключается и попадает в ту же мёртвую сессию. Так до тех пор, пока HTTP/2 сам не
// признает её мёртвой: пинг после 30 секунд тишины и ещё 15 секунд ожидания ответа.
// Снаружи это выглядит как «Телеграм подключается по 10 секунд, через раз».
//
// Что делаем:
//   - сессию, молчавшую дольше probeIdle, перед выдачей новому потоку проверяем пингом
//     с коротким таймаутом, подстроенным под задержку до сервера;
//   - не ответила и пуста — закрываем, поток получит свежую сессию без ошибки;
//   - не ответила, но в ней идут потоки — новых ей не даём и ждём признаков жизни ещё
//     condemnAfter, потом закрываем: висящие потоки обрываются, приложения переподключаются;
//   - признак жизни — любой прочитанный байт, а не только ответ на пинг: при загрузке
//     наш пинг стоит в очереди за данными, и по одному пингу живую сессию не отличить
//     от мёртвой;
//   - при каждом выборе сессии остальные молчащие проверяются в фоне: иначе сессию с
//     висящими потоками, которой клиент новые потоки и не предлагает, никто бы не проверил;
//   - поток h2mux, не получивший ответа сервера за tcpTimeout, запускает ту же проверку;
//   - ResetAll и ProbeAll зовёт приложение: смена сети и включение экрана.

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// healthConfig — пороги проверки. Свои у каждого клиента, чтобы тесты сжимали их, не трогая
// общие.
type healthConfig struct {
	// Сессию, из которой дольше этого ничего не приходило, перед выдачей проверяем. Пока
	// идёт трафик, проверять незачем: живость видна по чтению. HTTP/2 сам пингует после
	// 30 секунд тишины (`idleTimeout`), поэтому у бодрствующего телефона живая сессия
	// дольше ~30 с не молчит. Порог выше этого: проверка срабатывает только после сна
	// или заморозки приложения, а в обычной работе не добавляет пинг ко времени
	// открытия потока — иначе он попадал бы и в замер задержки узла (D-110).
	probeIdle time.Duration

	// Сколько ждать ответа на проверочный пинг: 4 × сглаженная задержка + 300 мс, в пределах.
	// Пока задержка не измерена — probeDefault. Нижняя граница — не меньше пробуждения радио:
	// проверка идёт только после долгой тишины, и первый пакет тогда ждёт, пока проснётся
	// Wi-Fi или сотовый модуль. На Infinix тестера живые ответы шли до 1,7 с, а пять сессий,
	// признанных мёртвыми при ожидании 1,0–2,5 с, ответили через 1,3–2,9 с (F-162).
	probeMin     time.Duration
	probeMax     time.Duration
	probeDefault time.Duration

	// Сессию с потоками, не ответившую на проверку, не рвём сразу: ждём признаков жизни
	// ещё столько. Дольше в мобильной сети живое соединение не молчит.
	condemnAfter time.Duration

	// Как часто, пока ждём приговора, смотреть, не пришло ли что-нибудь.
	condemnPoll time.Duration

	// Write-without-read threshold (D-687): if writes happen with zero reads for this
	// duration, send one lightweight PING. Kept strictly above defaultPingTimeout (7 s)
	// so idle ReadIdleTimeout probes never race with it. Zero disables the detector.
	unackedTimeout time.Duration

	// HTTP/2 transport timeouts for new h2mux client sessions (D-687). Zero falls back to defaults.
	pingTimeout      time.Duration
	writeByteTimeout time.Duration
}

var defaultHealth = healthConfig{
	probeIdle:        35 * time.Second,
	probeMin:         2 * time.Second,
	probeMax:         3 * time.Second,
	probeDefault:     2 * time.Second,
	condemnAfter:     8 * time.Second,
	condemnPoll:      250 * time.Millisecond,
	unackedTimeout:   8 * time.Second,
	pingTimeout:      defaultPingTimeout,
	writeByteTimeout: defaultWriteByteTimeout,
}

// sessionPinger — сессии, которые умеют пинговать: h2mux и yamux. smux не умеет.
type sessionPinger interface {
	ping(ctx context.Context) error
}

// liveStreamCounter — optional interface for sessions whose NumStreams includes
// non-live concurrency reservations (e.g. HTTP/2 pendingResets) so health checks
// only treat currently open streams as live (D-687).
type liveStreamCounter interface {
	liveStreams() int
}

// activityConn запоминает, когда из соединения последний раз что-то прочиталось, и
// отслеживает запись без ответного чтения (D-687) без пробуждений на простое.
// Время — по настенным часам: монотонные у Go во сне телефона стоят, а NAT оператора
// считает настоящее время.
type activityConn struct {
	net.Conn
	lastRead       atomic.Int64 // UnixNano
	unackedSince   atomic.Int64 // UnixNano of first write since last read; 0 when none
	unackedTimeout time.Duration

	mu         sync.Mutex
	closed     bool
	timer      *time.Timer
	timerArmed atomic.Bool
	onUnacked  func()
}

func newActivityConn(conn net.Conn, unackedTimeout time.Duration) *activityConn {
	c := &activityConn{
		Conn:           conn,
		unackedTimeout: unackedTimeout,
	}
	c.lastRead.Store(time.Now().UnixNano())
	return c
}

func (c *activityConn) setOnUnacked(fn func()) {
	if c.unackedTimeout <= 0 {
		return
	}
	c.mu.Lock()
	c.onUnacked = fn
	if !c.closed && fn != nil && c.unackedSince.Load() != 0 && !c.timerArmed.Load() {
		c.armTimerLocked()
	}
	c.mu.Unlock()
}

func (c *activityConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.lastRead.Store(time.Now().UnixNano())
		c.ResetUnacked()
	}
	return n, err
}

// ResetUnacked clears pending unacked-write tracking and stops its timer (D-687).
// Also called by http2.ClientConn when active streams drop to zero so stream-teardown
// writes (e.g. RST_STREAM) never trigger an idle wakeup or PING. Keeps c.mu a leaf lock.
func (c *activityConn) ResetUnacked() {
	if c.unackedSince.Load() != 0 {
		if c.unackedSince.Swap(0) != 0 && c.timerArmed.Load() {
			c.disarmTimer()
		}
	}
}

func (c *activityConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 && c.unackedTimeout > 0 && c.unackedSince.Load() == 0 {
		if c.unackedSince.CompareAndSwap(0, time.Now().UnixNano()) {
			c.armTimer()
		}
	}
	return n, err
}

func (c *activityConn) Close() error {
	c.mu.Lock()
	c.closed = true
	if c.timer != nil {
		c.timer.Stop()
	}
	c.timerArmed.Store(false)
	c.mu.Unlock()
	return c.Conn.Close()
}

func (c *activityConn) armTimer() {
	c.mu.Lock()
	if !c.closed && c.onUnacked != nil && !c.timerArmed.Load() {
		c.armTimerLocked()
	}
	c.mu.Unlock()
}

// armTimerLocked must be called with c.mu held and c.unackedTimeout > 0.
func (c *activityConn) armTimerLocked() {
	// Store timerArmed before re-checking unackedSince (Dekker pair with Read's Swap(0) + timerArmed.Load)
	// so a concurrent Read either disarms the timer or prevents us from arming it here.
	c.timerArmed.Store(true)
	if c.unackedSince.Load() == 0 {
		c.timerArmed.Store(false)
		return
	}
	if c.timer == nil {
		c.timer = time.AfterFunc(c.unackedTimeout, c.onTimer)
	} else {
		c.timer.Reset(c.unackedTimeout)
	}
}

func (c *activityConn) disarmTimer() {
	c.mu.Lock()
	if c.unackedSince.Load() == 0 {
		if c.timer != nil {
			c.timer.Stop()
		}
		c.timerArmed.Store(false)
	}
	c.mu.Unlock()
}

func (c *activityConn) onTimer() {
	c.mu.Lock()
	if c.closed || !c.timerArmed.Load() {
		c.mu.Unlock()
		return
	}
	since := c.unackedSince.Load()
	if since == 0 {
		c.timerArmed.Store(false)
		c.mu.Unlock()
		return
	}
	elapsed := time.Duration(time.Now().UnixNano() - since)
	if elapsed < c.unackedTimeout {
		remaining := c.unackedTimeout - elapsed
		if remaining > c.unackedTimeout {
			remaining = c.unackedTimeout
		}
		c.timer.Reset(remaining)
		c.mu.Unlock()
		return
	}
	c.timerArmed.Store(false)
	cb := c.onUnacked
	c.mu.Unlock()
	if cb != nil {
		cb()
	}
}

func (c *activityConn) Upstream() any {
	return c.Conn
}

func (c *activityConn) idle() time.Duration {
	return time.Duration(time.Now().UnixNano() - c.lastRead.Load())
}

// checkedSession — сессия клиента с проверкой живости. Клиент кладёт в список только их.
type checkedSession struct {
	abstractSession
	conn   *activityConn
	client *Client

	access        sync.Mutex
	suspect       bool         // новых потоков не даём, ждём приговора
	quarantined   bool         // ducker (D-687): temporary exclusion during onStall probe
	quarantineGen uint64       // ducker (D-687): prevents an older probe from clearing a newer quarantine
	probing       *probeResult // идущая проверка, общая для всех, кто её ждёт
}

type probeResult struct {
	done  chan struct{}
	err   error
	alive bool
}

func newCheckedSession(session abstractSession, conn *activityConn, client *Client) *checkedSession {
	s := &checkedSession{abstractSession: session, conn: conn, client: client}
	if h2, ok := session.(*h2MuxClientSession); ok {
		h2.onStall = s.stalled
	}
	if _, ok := session.(sessionPinger); ok {
		conn.setOnUnacked(s.onUnacked)
	}
	return s
}

func (s *checkedSession) CanTakeNewRequest() bool {
	return !s.isExcluded() && s.abstractSession.CanTakeNewRequest()
}

// ducker (D-687): fail fast if the session was quarantined or marked suspect
// between Client.pick and Open so Client.openStream retries immediately.
func (s *checkedSession) Open(tcpTimeout time.Duration) (net.Conn, error) {
	if s.isExcluded() {
		return nil, net.ErrClosed
	}
	return s.abstractSession.Open(tcpTimeout)
}

func (s *checkedSession) liveStreams() int {
	if c, ok := s.abstractSession.(liveStreamCounter); ok {
		return c.liveStreams()
	}
	return s.NumStreams()
}

func (s *checkedSession) isExcluded() bool {
	s.access.Lock()
	defer s.access.Unlock()
	return s.suspect || s.quarantined
}

func (s *checkedSession) isSuspect() bool {
	s.access.Lock()
	defer s.access.Unlock()
	return s.suspect
}

func (s *checkedSession) clearQuarantine(gen uint64) {
	s.access.Lock()
	if s.quarantineGen == gen {
		s.quarantined = false
	}
	s.access.Unlock()
}

func (s *checkedSession) needsProbe() bool {
	return s.conn.idle() > s.client.health.probeIdle
}

// verify отвечает, можно ли отдать сессию новому потоку. Зовётся без Client.access:
// проверка ждёт сеть, и держать при этом замок клиента — значит тормозить всех.
// Caller ctx cancellation stops waiting without killing or condemning the session;
// the background probe finishes on its own (D-687).
func (s *checkedSession) verify(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	pinger, ok := s.abstractSession.(sessionPinger)
	if !ok {
		// smux пинговать не умеет. Пустую сессию дешевле открыть заново, чем гадать;
		// сессию с потоками оставляем, как было в апстриме.
		if s.liveStreams() == 0 {
			s.closeSilent("idle smux session")
			return false, nil
		}
		return true, nil
	}

	res, err := s.probe(ctx, pinger, s.client.probeTimeout())
	if err != nil {
		return false, err
	}
	return res.alive, nil
}

func (s *checkedSession) verifyBackground() {
	_, _ = s.verify(context.Background())
}

// stalled — поток h2mux не получил ответа сервера за tcpTimeout. Временно убираем сессию
// из ротации на время проверки, не разрывая активные потоки (D-687).
func (s *checkedSession) stalled() {
	if s.IsClosed() {
		return
	}
	s.access.Lock()
	if s.suspect {
		s.access.Unlock()
		return
	}
	s.quarantined = true
	s.quarantineGen++
	gen := s.quarantineGen
	s.access.Unlock()
	stallMark := s.conn.lastRead.Load()

	go s.verifyStall(gen, stallMark)
}

func (s *checkedSession) verifyStall(gen uint64, stallMark int64) {
	defer s.clearQuarantine(gen)
	pinger, ok := s.abstractSession.(sessionPinger)
	if !ok {
		if s.liveStreams() == 0 {
			s.closeSilent("stalled non-pingable session")
		}
		return
	}
	// Cap at 2 probes so a backward wall-clock jump cannot spin indefinitely.
	for attempt := 0; attempt < 2; attempt++ {
		if s.IsClosed() {
			return
		}
		res, err := s.probe(context.Background(), pinger, s.client.probeTimeout())
		if err != nil || !res.alive {
			return
		}
		if res.err == nil || s.conn.lastRead.Load() > stallMark {
			return
		}
		// Joined an older probe that passed only on reads prior to this stall; re-probe once.
	}
}

// onUnacked triggers one lightweight probe when writes went unanswered for unackedTimeout (D-687).
// Leaves the session eligible for streams until the probe actually fails so slow live servers stay unaffected.
func (s *checkedSession) onUnacked() {
	if s.IsClosed() {
		return
	}
	since := s.conn.unackedSince.Load()
	if since == 0 {
		return
	}
	if time.Duration(time.Now().UnixNano()-since) < s.conn.unackedTimeout {
		// Re-arm in case wall clock jumped backward between onTimer and here; no-op if a
		// concurrent Read+Write already armed a newer timer.
		s.conn.armTimer()
		return
	}
	if s.liveStreams() == 0 || s.isSuspect() {
		// Clear expired idle/suspect timestamp so future active-stream writes can arm the timer again.
		s.conn.unackedSince.CompareAndSwap(since, 0)
		return
	}
	go func() {
		alive, _ := s.verify(context.Background())
		if alive {
			// If verify joined an older probe whose read predated since, clear since so
			// future writes are not left permanently disarmed.
			s.conn.unackedSince.CompareAndSwap(since, 0)
		}
	}()
}

// probe шлёт пинг; одновременные вызовы ждут один и тот же пинг и уважают отмену ctx.
// The shared probe goroutine is bounded by timeout (independent of any single caller's ctx)
// and applies the liveness transition before waking waiters.
func (s *checkedSession) probe(ctx context.Context, pinger sessionPinger, timeout time.Duration) (*probeResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.access.Lock()
	result := s.probing
	if result == nil {
		result = &probeResult{done: make(chan struct{})}
		s.probing = result
		mark := s.conn.lastRead.Load()
		go func() {
			probeCtx, cancel := context.WithTimeout(context.Background(), timeout)
			start := time.Now()
			silent := s.conn.idle().Round(time.Second)
			pingErr := pinger.ping(probeCtx)
			cancel()
			// В подробном журнале видно, ловила ли проверка мёртвые сессии: по нему и
			// разбираем жалобы «подключается по 10 секунд».
			if pingErr == nil {
				rtt := time.Since(start)
				s.client.observeRTT(rtt)
				s.client.logger.Debug("mux: session alive after ", silent, " of silence, ping ", rtt.Round(time.Millisecond))
			} else {
				s.client.logger.Debug("mux: no ping answer in ", timeout, " after ", silent, " of silence")
			}

			closed := s.IsClosed()
			alive := !closed && (pingErr == nil || s.conn.lastRead.Load() > mark)
			result.err = pingErr
			result.alive = alive

			if alive {
				s.clearSuspect()
			} else if !closed {
				if s.liveStreams() == 0 {
					s.closeSilent("no answer to ping")
				} else {
					s.condemn(pinger, mark)
				}
			}

			s.access.Lock()
			s.probing = nil
			s.access.Unlock()
			close(result.done)
		}()
	}
	s.access.Unlock()
	select {
	case <-result.done:
		return result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// condemn: новых потоков не даём и ждём признаков жизни condemnAfter. Дождались —
// сессия снова в строю; нет — закрываем, и висящие в ней потоки обрываются сразу, а не
// через полминуты.
func (s *checkedSession) condemn(pinger sessionPinger, mark int64) {
	s.access.Lock()
	if s.suspect {
		s.quarantined = false
		s.access.Unlock()
		return
	}
	s.suspect = true
	s.quarantined = false
	s.access.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), s.client.health.condemnAfter)
		defer cancel()

		answered := make(chan error, 1)
		go func() { answered <- pinger.ping(ctx) }()

		ticker := time.NewTicker(s.client.health.condemnPoll)
		defer ticker.Stop()

		for {
			select {
			case err := <-answered:
				if s.IsClosed() {
					return
				}
				if err == nil || s.conn.lastRead.Load() > mark {
					s.clearSuspect()
					s.client.logger.Debug("mux: silent session came back")
					return
				}
				s.closeSilent("no sign of life with open streams")
				return
			case <-ticker.C:
				if s.IsClosed() {
					return
				}
				if s.conn.lastRead.Load() > mark {
					s.clearSuspect()
					s.client.logger.Debug("mux: silent session came back")
					return
				}
			}
		}
	}()
}

func (s *checkedSession) clearSuspect() {
	s.access.Lock()
	s.suspect = false
	s.access.Unlock()
}

func (s *checkedSession) closeSilent(reason string) {
	if s.IsClosed() {
		return
	}
	s.client.logger.Info("mux: closing dead session (", reason, ", silent for ",
		s.conn.idle().Round(time.Millisecond), ", streams ", s.liveStreams(), ")")
	_ = s.Close()
}

// probeTimeout — сколько ждать ответа на пинг до этого сервера.
func (c *Client) probeTimeout() time.Duration {
	srtt := time.Duration(c.srtt.Load())
	if srtt == 0 {
		return c.health.probeDefault
	}
	timeout := 4*srtt + 300*time.Millisecond
	if timeout < c.health.probeMin {
		return c.health.probeMin
	}
	if timeout > c.health.probeMax {
		return c.health.probeMax
	}
	return timeout
}

// observeRTT — сглаженная задержка до сервера, как у TCP: новое значение весит 1/8.
func (c *Client) observeRTT(rtt time.Duration) {
	old := c.srtt.Load()
	if old == 0 {
		c.srtt.Store(int64(rtt))
		return
	}
	c.srtt.Store(old + (int64(rtt)-old)/8)
}

// probeOthers в фоне проверяет остальные молчащие сессии клиента. Без этого сессия с
// висящими потоками не проверялась бы вовсе: по умолчанию клиент отдаёт новым потокам
// только пустые сессии, а занятую обходит и открывает новую — и мёртвая держала бы свои
// потоки до пинга самого HTTP/2, до 45 секунд.
func (c *Client) probeOthers(chosen abstractSession) {
	for _, s := range c.sessionsSnapshot() {
		if abstractSession(s) != chosen && s.needsProbe() {
			go s.verifyBackground()
		}
	}
}

// sessionsSnapshot — живые сессии клиента, без замка на время работы с ними.
func (c *Client) sessionsSnapshot() []*checkedSession {
	c.access.Lock()
	defer c.access.Unlock()
	var sessions []*checkedSession
	for _, session := range c.connections.Array() {
		if checked, ok := session.(*checkedSession); ok && !checked.IsClosed() {
			sessions = append(sessions, checked)
		}
	}
	return sessions
}

// Реестр клиентов: события телефона приходят не к конкретному узлу, а ко всем сразу.
// Устаревшие узлы mihomo закрывает финализатором, и Close убирает клиента отсюда.
var registry = struct {
	sync.Mutex
	clients map[*Client]struct{}
}{clients: make(map[*Client]struct{})}

func register(c *Client) {
	registry.Lock()
	registry.clients[c] = struct{}{}
	registry.Unlock()
}

func unregister(c *Client) {
	registry.Lock()
	delete(registry.clients, c)
	registry.Unlock()
}

func registered() []*Client {
	registry.Lock()
	defer registry.Unlock()
	clients := make([]*Client, 0, len(registry.clients))
	for c := range registry.clients {
		clients = append(clients, c)
	}
	return clients
}

// ResetAll закрывает все сессии мультиплекса: телефон сменил сеть, и каналы через
// прежнюю либо уже мертвы, либо умрут вместе с ней. Следующий поток откроет новую
// сессию через новую сеть.
func ResetAll() {
	for _, c := range registered() {
		c.Reset()
	}
}

// ProbeAll проверяет сессии, молчавшие дольше probeIdle: экран включился, и человек вот-вот
// откроет приложение. К этому моменту мёртвые сессии уже будут закрыты, а живые —
// подтверждены. Не ждёт результата.
func ProbeAll() {
	probeAll(false)
}

// ProbeAllForce проверяет все открытые сессии сразу, не оглядываясь на probeIdle:
// текущая сеть вернула validated false -> true (D-687). Не ждёт результата.
func ProbeAllForce() {
	probeAll(true)
}

func probeAll(force bool) {
	for _, c := range registered() {
		for _, s := range c.sessionsSnapshot() {
			if force || s.needsProbe() {
				go s.verifyBackground()
			}
		}
	}
}
