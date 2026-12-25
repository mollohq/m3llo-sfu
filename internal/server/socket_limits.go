package server

import (
	"fmt"
	"runtime/debug"
	"sync"

	"github.com/mollohq/m3llo-sfu/internal/logging"
)

// The socket caps, as named in the ws_socket_limit log.
const (
	socketLimitTotal   = "total"
	socketLimitPerIP   = "per_ip"
	socketLimitPerUser = "per_user"
)

// socketLimiter counts open signaling sockets against the caps of the
// config (01-SFU.md section 4.3): in total, per client address and per
// account. A cap of 0 is off. A nil limiter limits nothing.
type socketLimiter struct {
	maxTotal   int
	maxPerIP   int
	maxPerUser int

	mu     sync.Mutex
	total  int
	byIP   map[string]int
	byUser map[string]int
}

func newSocketLimiter(cfg Config) *socketLimiter {
	return &socketLimiter{
		maxTotal:   cfg.MaxSockets,
		maxPerIP:   cfg.MaxSocketsPerIP,
		maxPerUser: cfg.MaxSocketsPerUser,
		byIP:       make(map[string]int),
		byUser:     make(map[string]int),
	}
}

// acquire takes a slot for one socket. It returns "" when the socket may
// open, or the name of the cap that refuses it.
func (l *socketLimiter) acquire(ip, user string) string {
	if l == nil {
		return ""
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case l.maxTotal > 0 && l.total >= l.maxTotal:
		return socketLimitTotal
	case l.maxPerIP > 0 && l.byIP[ip] >= l.maxPerIP:
		return socketLimitPerIP
	case l.maxPerUser > 0 && l.byUser[user] >= l.maxPerUser:
		return socketLimitPerUser
	}
	l.total++
	l.byIP[ip]++
	l.byUser[user]++
	return ""
}

// release gives back a slot that acquire took.
func (l *socketLimiter) release(ip, user string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.total--
	l.byIP[ip]--
	if l.byIP[ip] <= 0 {
		delete(l.byIP, ip)
	}
	l.byUser[user]--
	if l.byUser[user] <= 0 {
		delete(l.byUser, user)
	}
}

// logPanic logs a recovered panic with its stack.
func logPanic(logger *logging.Logger, where, user string, r any) {
	if logger == nil {
		return
	}
	logger.Error("panic_recovered", logging.D{
		"where": where,
		"user":  user,
		"panic": truncate(fmt.Sprint(r), 200),
		"stack": truncate(string(debug.Stack()), 8<<10),
	})
}

// recoverPeerPanic is deferred by a goroutine of a peer, after its other
// defers, so it runs first. A panic there is logged and closes the peer's
// socket: the signaling loop then removes the peer from its session as on
// any disconnect, and the process goes on. It takes no lock, since the
// panic may have left one held.
func recoverPeerPanic(logger *logging.Logger, peer *Peer, where string) {
	r := recover()
	if r == nil {
		return
	}
	user := ""
	if peer != nil {
		user = peer.UserID
	}
	logPanic(logger, where, user, r)
	if peer != nil && peer.WS != nil {
		_ = peer.WS.Close()
	}
}
