package server

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mollohq/m3llo-sfu/internal/auth"
	"github.com/mollohq/m3llo-sfu/internal/logging"
	"github.com/mollohq/m3llo-sfu/internal/metrics"
)

// limitTestServer serves /ws with test mode on and the socket limits of
// limits. It returns the server and the test-mode URL of a voice socket.
func limitTestServer(t *testing.T, limits Config) (*Server, string) {
	t.Helper()
	s := newStreamTestServer(newTestAPI())
	s.config.TestPassword = "tp"
	s.config.JoinTimeout = limits.JoinTimeout
	s.config.MaxSockets = limits.MaxSockets
	s.config.MaxSocketsPerIP = limits.MaxSocketsPerIP
	s.config.MaxSocketsPerUser = limits.MaxSocketsPerUser
	s.sockets = newSocketLimiter(s.config)
	ts := httptest.NewServer(http.HandlerFunc(s.handleWebSocket))
	t.Cleanup(ts.Close)
	return s, "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws?test_password=tp&test_type=voice"
}

// dialStatus dials url. It returns the socket, or the HTTP status that
// refused it.
func dialStatus(t *testing.T, url string) (*websocket.Conn, int) {
	t.Helper()
	c, resp, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		if resp == nil {
			t.Fatalf("dial: %v", err)
		}
		return nil, resp.StatusCode
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, http.StatusSwitchingProtocols
}

func mustDial(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	c, status := dialStatus(t, url)
	if c == nil {
		t.Fatalf("dial refused with %d", status)
	}
	return c
}

// waitClosed reads c until the server closes it, and returns the read
// error. It fails the test when c is still open after within.
func waitClosed(t *testing.T, c *websocket.Conn, within time.Duration) error {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(within))
	for {
		if _, _, err := c.ReadMessage(); err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				t.Fatalf("socket still open after %v", within)
			}
			return err
		}
	}
}

// eventLog collects the log events of a logger.
type eventLog struct {
	mu     sync.Mutex
	events []logging.Entry
}

func captureEvents(l *logging.Logger) *eventLog {
	e := &eventLog{}
	l.SetSink(func(_ int64, entry logging.Entry, _ []byte) {
		e.mu.Lock()
		e.events = append(e.events, entry)
		e.mu.Unlock()
	})
	return e
}

func (e *eventLog) find(event string) (logging.Entry, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, entry := range e.events {
		if entry.Event == event {
			return entry, true
		}
	}
	return logging.Entry{}, false
}

// A socket that does not join a session in the join timeout is closed. A
// join that the SFU refuses does not count as a join.
func TestSocketThatDoesNotJoinIsClosed(t *testing.T) {
	_, url := limitTestServer(t, Config{JoinTimeout: 300 * time.Millisecond})
	c := mustDial(t, url)

	sendSignaling(t, c, "join_stream", JoinStreamData{SessionID: "s", Role: "viewer"})
	if code := errorCode(t, nextReply(t, c)); code != "INVALID_TOKEN" {
		t.Fatalf("join_stream on a voice socket: got %s, want INVALID_TOKEN", code)
	}

	err := waitClosed(t, c, 3*time.Second)
	if !websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
		t.Fatalf("got %v, want close 1008 (policy violation)", err)
	}
	if ce := (*websocket.CloseError)(nil); errors.As(err, &ce) && ce.Text != "join_timeout" {
		t.Fatalf("close reason %q, want join_timeout", ce.Text)
	}
}

// A socket that joined keeps reading after the join timeout.
func TestJoinedSocketOutlivesTheJoinTimeout(t *testing.T) {
	_, url := limitTestServer(t, Config{JoinTimeout: 300 * time.Millisecond})
	c := mustDial(t, url)

	sendSignaling(t, c, "join_voice", JoinVoiceData{CrewID: "crew", ChannelID: "ch"})
	if msg := nextReply(t, c); msg.Type != "joined" {
		t.Fatalf("join: got %s", msg.Type)
	}
	time.Sleep(900 * time.Millisecond)
	sendSignaling(t, c, "join_voice", JoinVoiceData{CrewID: "crew", ChannelID: "ch"})
	if code := errorCode(t, nextReply(t, c)); code != "INVALID_REQUEST" {
		t.Fatalf("second join after the timeout: got %s, want INVALID_REQUEST", code)
	}
}

// One client address holds at most MaxSocketsPerIP sockets. A closed socket
// gives its slot back.
func TestSocketsPerAddressAreCapped(t *testing.T) {
	_, url := limitTestServer(t, Config{MaxSocketsPerIP: 2})
	first := mustDial(t, url)
	mustDial(t, url)
	if _, status := dialStatus(t, url); status != http.StatusTooManyRequests {
		t.Fatalf("third socket from one address: got %d, want 429", status)
	}

	_ = first.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		c, status := dialStatus(t, url)
		if c != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("closed socket did not give its slot back: got %d", status)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// One account holds at most MaxSocketsPerUser sockets. Other accounts are
// not affected.
func TestSocketsPerAccountAreCapped(t *testing.T) {
	_, url := limitTestServer(t, Config{MaxSocketsPerUser: 1})
	mustDial(t, url+"&test_user_id=u1")
	if _, status := dialStatus(t, url+"&test_user_id=u1"); status != http.StatusTooManyRequests {
		t.Fatalf("second socket of one account: got %d, want 429", status)
	}
	mustDial(t, url+"&test_user_id=u2")
}

// The SFU holds at most MaxSockets sockets.
func TestTotalSocketsAreCapped(t *testing.T) {
	_, url := limitTestServer(t, Config{MaxSockets: 2})
	mustDial(t, url)
	mustDial(t, url)
	if _, status := dialStatus(t, url); status != http.StatusServiceUnavailable {
		t.Fatalf("socket over the total: got %d, want 503", status)
	}
}

// The defaults leave room for a crew of 50 behind one address, each member
// in voice and in a stream from two devices. 0 turns a limit off.
func TestSocketLimitDefaults(t *testing.T) {
	for _, k := range []string{"SFU_JOIN_TIMEOUT_S", "SFU_MAX_SOCKETS", "SFU_MAX_SOCKETS_PER_IP", "SFU_MAX_SOCKETS_PER_USER"} {
		t.Setenv(k, "")
	}
	cfg := ConfigFromEnv()
	if cfg.JoinTimeout != 10*time.Second || cfg.MaxSockets != 10_000 ||
		cfg.MaxSocketsPerIP != 256 || cfg.MaxSocketsPerUser != 16 {
		t.Fatalf("defaults: join %v, total %d, per address %d, per account %d",
			cfg.JoinTimeout, cfg.MaxSockets, cfg.MaxSocketsPerIP, cfg.MaxSocketsPerUser)
	}

	t.Setenv("SFU_JOIN_TIMEOUT_S", "0")
	t.Setenv("SFU_MAX_SOCKETS_PER_IP", "5")
	cfg = ConfigFromEnv()
	if cfg.JoinTimeout != 0 || cfg.MaxSocketsPerIP != 5 {
		t.Fatalf("from env: join %v, per address %d", cfg.JoinTimeout, cfg.MaxSocketsPerIP)
	}
}

// A panic while the SFU handles one signaling message ends that socket and
// is logged. The server goes on serving other sockets.
func TestPanicInASignalingHandlerEndsOnlyThatSocket(t *testing.T) {
	// No session store: a join panics on the nil store.
	s := &Server{Logger: logging.New("error"), metrics: metrics.New()}
	events := captureEvents(s.Logger)
	claims := &auth.Claims{UserID: "u1", Type: "voice", Role: "member"}

	c := dialSignalingLoop(t, s, claims)
	sendSignaling(t, c, "join_voice", JoinVoiceData{CrewID: "crew", ChannelID: "ch"})
	waitClosed(t, c, 3*time.Second)
	entry, ok := events.find("panic_recovered")
	if !ok {
		t.Fatal("no panic_recovered log entry")
	}
	if entry.Data["where"] != "signaling" {
		t.Fatalf("where = %v, want signaling", entry.Data["where"])
	}

	other := dialSignalingLoop(t, s, &auth.Claims{UserID: "u2", Type: "voice", Role: "member"})
	sendSignaling(t, other, "join_stream", JoinStreamData{SessionID: "s", Role: "viewer"})
	if code := errorCode(t, nextReply(t, other)); code != "INVALID_TOKEN" {
		t.Fatalf("other socket: got %s, want INVALID_TOKEN", code)
	}
}

// A panic in a goroutine of a peer closes that peer's socket and is logged.
func TestPanicInAPeerGoroutineClosesThatPeer(t *testing.T) {
	logger := logging.New("error")
	events := captureEvents(logger)
	serverConn := make(chan *websocket.Conn, 1)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serverConn <- c
	}))
	t.Cleanup(ts.Close)
	c := mustDial(t, "ws"+strings.TrimPrefix(ts.URL, "http"))
	peer := NewPeer("u1", "member", <-serverConn, logger)

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer recoverPeerPanic(logger, peer, "test_reader")
		var m map[string]int
		m["boom"]++ // assignment to a nil map panics
	}()
	<-done

	waitClosed(t, c, 3*time.Second)
	entry, ok := events.find("panic_recovered")
	if !ok {
		t.Fatal("no panic_recovered log entry")
	}
	if entry.Data["where"] != "test_reader" || entry.UserID != "u1" {
		t.Fatalf("where %v, user %q", entry.Data["where"], entry.UserID)
	}
}
