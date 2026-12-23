package server

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

// controlTestClient is a stream member with a real Pion PeerConnection and
// a "control" DataChannel to the SFU. It records every control message from
// the moment the channel opens.
type controlTestClient struct {
	peer    *Peer
	pc      *webrtc.PeerConnection
	control *webrtc.DataChannel
	binary  chan []byte
	text    chan string
	// stall, when set, blocks the client's read of the control channel
	// on the first binary message until release is closed.
	stall   atomic.Bool
	release chan struct{}
}

func connectControlTestClient(t *testing.T, s *Server, sessionID, user, role string) *controlTestClient {
	t.Helper()
	c := &controlTestClient{
		binary:  make(chan []byte, 256),
		text:    make(chan string, 64),
		release: make(chan struct{}),
	}
	t.Cleanup(func() {
		if c.stall.Load() {
			close(c.release)
		}
	})
	c.control, _, _, c.peer, c.pc = dataChannelTestClientIn(t, s, false, sessionID, user, role,
		func(msg webrtc.DataChannelMessage) {
			if msg.IsString {
				c.text <- string(msg.Data)
				return
			}
			if c.stall.Load() {
				// Pion calls OnMessage from the channel's read loop: while
				// it blocks, the client reads nothing and the SCTP receive
				// window closes.
				<-c.release
				return
			}
			c.binary <- msg.Data
		})
	waitFor(t, user+": the control channel opens", func() bool {
		return c.control.ReadyState() == webrtc.DataChannelStateOpen
	})
	return c
}

// ready returns when the SFU answers a ping on the channel: the SFU then
// reads the messages of this member.
func (c *controlTestClient) ready(t *testing.T) {
	t.Helper()
	const ping = `{"type":"ping","ts":1}`
	waitFor(t, c.peer.UserID+": a pong", func() bool {
		_ = c.control.SendText(ping)
		select {
		case <-c.text:
			return true
		case <-time.After(100 * time.Millisecond):
			return false
		}
	})
	// Drop the pongs of the pings that the SFU answered late.
	time.Sleep(50 * time.Millisecond)
	for len(c.text) > 0 {
		<-c.text
	}
}

func (c *controlTestClient) send(t *testing.T, data []byte) {
	t.Helper()
	if err := c.control.Send(data); err != nil {
		t.Fatalf("%s: send %d bytes: %v", c.peer.UserID, len(data), err)
	}
}

func (c *controlTestClient) expectBinary(t *testing.T, what string, want []byte) {
	t.Helper()
	select {
	case got := <-c.binary:
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: %s: got %s, want %s", c.peer.UserID, what, describeControl(got), describeControl(want))
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("%s: %s: no binary control message in 3 s, want %s", c.peer.UserID, what, describeControl(want))
	}
}

func (c *controlTestClient) expectNoBinary(t *testing.T, what string, wait time.Duration) {
	t.Helper()
	select {
	case got := <-c.binary:
		t.Fatalf("%s: %s: got %s, want no message", c.peer.UserID, what, describeControl(got))
	case <-time.After(wait):
	}
}

// collectBinary returns the binary messages that arrive until no message
// comes for quiet.
func (c *controlTestClient) collectBinary(first, quiet time.Duration) [][]byte {
	var got [][]byte
	wait := first
	for {
		select {
		case m := <-c.binary:
			got = append(got, m)
			wait = quiet
		case <-time.After(wait):
			return got
		}
	}
}

func describeControl(d []byte) string {
	if len(d) > 12 {
		return fmt.Sprintf("[% x ...] (%d bytes)", d[:12], len(d))
	}
	return fmt.Sprintf("[% x]", d)
}

// The host message family (first byte 0x04).
func hostPauseV1(state byte) []byte         { return []byte{0x04, 0x03, state} }
func hostPauseV2(state, reason byte) []byte { return []byte{0x04, 0x03, state, reason} }
func hostIdle(idle byte) []byte             { return []byte{0x04, 0x04, idle} }
func hostRung(w, h uint16, fps byte) []byte {
	return []byte{0x04, 0x05, byte(w >> 8), byte(w), byte(h >> 8), byte(h), fps}
}

func hostCursor(x, y int32) []byte {
	m := []byte{0x04, 0x02, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0}
	binary.LittleEndian.PutUint32(m[2:], uint32(x))
	binary.LittleEndian.PutUint32(m[6:], uint32(y))
	return m
}

func hostCursorShape(x, y int32, w, h uint16, fill byte) []byte {
	m := hostCursor(x, y)
	m[11] = 1
	m = binary.LittleEndian.AppendUint16(m, w)
	m = binary.LittleEndian.AppendUint16(m, h)
	rgba := bytes.Repeat([]byte{fill}, int(w)*int(h)*4)
	for i := range rgba {
		rgba[i] ^= byte(i)
	}
	return append(m, rgba...)
}

func relayOf(t *testing.T, s *Server, sessionID string) StreamRelaySnapshot {
	t.Helper()
	sess, ok := s.sessions.Get(sessionID)
	if !ok {
		t.Fatalf("no session %s", sessionID)
	}
	return sess.(*StreamSession).RelaySnapshot()
}

// (a) Each binary message of the host goes to every viewer.
func TestStreamHostControlReachesEveryViewer(t *testing.T) {
	s := newStreamTestServer(newTestAPI())
	host := connectControlTestClient(t, s, "fanout", "host", "host")
	v1 := connectControlTestClient(t, s, "fanout", "v1", "viewer")
	v2 := connectControlTestClient(t, s, "fanout", "v2", "viewer")
	host.ready(t)
	v1.ready(t)
	v2.ready(t)

	host.send(t, hostPauseV1(1))
	host.send(t, hostPauseV2(1, 2))
	for _, v := range []*controlTestClient{v1, v2} {
		v.expectBinary(t, "pause v1", hostPauseV1(1))
		v.expectBinary(t, "pause v2", hostPauseV2(1, 2))
	}
	waitFor(t, "the host counters", func() bool {
		r := relayOf(t, s, "fanout")
		return r.ControlHostInPackets == 2 && r.ControlHostForwarded == 4
	})
	if r := relayOf(t, s, "fanout"); r.ControlInPackets != 0 || r.ControlForwarded != 0 {
		t.Fatalf("viewer-to-host counters moved for host messages: in %d, forwarded %d",
			r.ControlInPackets, r.ControlForwarded)
	}
}

// (b) A viewer whose control channel opens late gets the last host state,
// in the order pause v1, pause v2, rung, idle, cursor shape, cursor, and
// no older message of the same kind.
func TestStreamLateViewerGetsTheLastHostState(t *testing.T) {
	for _, tc := range []struct {
		name      string
		shapeLast bool
	}{
		{"cursor after shape", false},
		{"shape is the last cursor", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStreamTestServer(newTestAPI())
			host := connectControlTestClient(t, s, "late", "host", "host")
			early := connectControlTestClient(t, s, "late", "early", "viewer")
			host.ready(t)
			early.ready(t)

			old := [][]byte{
				hostPauseV1(1), hostPauseV2(1, 1), hostRung(1920, 1080, 60), hostIdle(1),
				hostCursorShape(5, 5, 16, 16, 0x11), hostCursor(6, 6),
			}
			shape := hostCursorShape(30, 40, 32, 32, 0x22)
			cursor := hostCursor(31, 41)
			latest := [][]byte{
				hostPauseV1(0), hostPauseV2(0, 3), hostRung(1280, 720, 30), hostIdle(0),
				shape,
			}
			if !tc.shapeLast {
				latest = append(latest, cursor)
			}
			// Kinds in a mixed order, as a host sends them.
			sent := append(append([][]byte{}, old...),
				hostCursor(7, 7), latest[3], latest[2], latest[0], latest[1], latest[4])
			if !tc.shapeLast {
				sent = append(sent, cursor)
			}
			for _, m := range sent {
				host.send(t, m)
			}
			for i, m := range sent {
				early.expectBinary(t, "live message "+strconv.Itoa(i), m)
			}

			late := connectControlTestClient(t, s, "late", "late", "viewer")
			got := late.collectBinary(3*time.Second, 500*time.Millisecond)
			if len(got) != len(latest) {
				for i, m := range got {
					t.Logf("got %d: %s", i, describeControl(m))
				}
				t.Fatalf("the late viewer got %d messages, want %d", len(got), len(latest))
			}
			for i := range latest {
				if !bytes.Equal(got[i], latest[i]) {
					t.Fatalf("replay %d: got %s, want %s", i, describeControl(got[i]), describeControl(latest[i]))
				}
			}
		})
	}
}

// (c) A host ping gets a pong and goes to no viewer.
func TestStreamHostPingIsNotForwarded(t *testing.T) {
	s := newStreamTestServer(newTestAPI())
	host := connectControlTestClient(t, s, "ping", "host", "host")
	v := connectControlTestClient(t, s, "ping", "v", "viewer")
	v.ready(t)
	host.ready(t) // a ping and its pong
	host.send(t, hostIdle(1))
	v.expectBinary(t, "the message after the host ping", hostIdle(1))
	select {
	case txt := <-v.text:
		t.Fatalf("the viewer got the host's text %q", txt)
	default:
	}
}

// (d) A viewer message goes to the host and not to another viewer.
func TestStreamViewerControlGoesOnlyToTheHost(t *testing.T) {
	s := newStreamTestServer(newTestAPI())
	host := connectControlTestClient(t, s, "v2h", "host", "host")
	v1 := connectControlTestClient(t, s, "v2h", "v1", "viewer")
	v2 := connectControlTestClient(t, s, "v2h", "v2", "viewer")
	host.ready(t)
	v1.ready(t)
	v2.ready(t)

	request := []byte{0x09, 0x01, 0x02}
	v1.send(t, request)
	host.expectBinary(t, "the viewer message", request)
	host.send(t, hostIdle(1))
	v2.expectBinary(t, "the first message to the other viewer", hostIdle(1))
	v1.expectBinary(t, "the first message to the sender", hostIdle(1))
	if r := relayOf(t, s, "v2h"); r.ControlInPackets != 1 || r.ControlForwarded != 1 {
		t.Fatalf("viewer-to-host counters: in %d, forwarded %d, want 1 and 1",
			r.ControlInPackets, r.ControlForwarded)
	}
}

// (e) A host message over maxHostControlMessageBytes is dropped and counted.
func TestStreamOversizeHostControlIsDropped(t *testing.T) {
	s := newStreamTestServer(newTestAPI())
	host := connectControlTestClient(t, s, "oversize", "host", "host")
	v := connectControlTestClient(t, s, "oversize", "v", "viewer")
	host.ready(t)
	v.ready(t)

	big := make([]byte, maxHostControlMessageBytes+1)
	big[0], big[1] = 0x04, 0x02
	host.send(t, big)
	host.send(t, hostPauseV1(1))
	v.expectBinary(t, "the message after the oversize one", hostPauseV1(1))
	waitFor(t, "the oversize counter", func() bool {
		return relayOf(t, s, "oversize").ControlHostOversize == 1
	})
}

// The largest valid cursor message (65552 bytes) goes from a Pion host
// through the SFU to a Pion viewer, live and in the replay.
func TestStreamLargestCursorShapeReachesTheViewer(t *testing.T) {
	s := newStreamTestServer(newTestAPI())
	host := connectControlTestClient(t, s, "big", "host", "host")
	v := connectControlTestClient(t, s, "big", "v", "viewer")
	host.ready(t)
	v.ready(t)

	shape := hostCursorShape(1, 2, 128, 128, 0x5a)
	if len(shape) != 65552 {
		t.Fatalf("the largest cursor message is %d bytes, want 65552", len(shape))
	}
	if len(shape) > maxHostControlMessageBytes {
		t.Fatalf("the limit %d does not admit the largest cursor message", maxHostControlMessageBytes)
	}
	host.send(t, shape)
	v.expectBinary(t, "the largest cursor shape", shape)

	late := connectControlTestClient(t, s, "big", "late", "viewer")
	late.expectBinary(t, "the replayed largest cursor shape", shape)
	if r := relayOf(t, s, "big"); r.ControlHostDropped != 0 || r.ControlHostOversize != 0 {
		t.Fatalf("dropped %d, oversize %d, want 0", r.ControlHostDropped, r.ControlHostOversize)
	}
}

// (f) The last state belongs to the host instance: a viewer that connects
// after the host left, or after a new host replaced it, gets no old state.
func TestStreamHostStateIsClearedWithTheHost(t *testing.T) {
	t.Run("host left", func(t *testing.T) {
		s := newStreamTestServer(newTestAPI())
		host := connectControlTestClient(t, s, "left", "host", "host")
		v1 := connectControlTestClient(t, s, "left", "v1", "viewer")
		host.ready(t)
		v1.ready(t)
		host.send(t, hostPauseV1(1))
		v1.expectBinary(t, "pause", hostPauseV1(1))

		s.removePeerMembership(host.peer)
		v2 := connectControlTestClient(t, s, "left", "v2", "viewer")
		v2.expectNoBinary(t, "state of the host that left", 700*time.Millisecond)
	})
	t.Run("host replaced", func(t *testing.T) {
		s := newStreamTestServer(newTestAPI())
		first := connectControlTestClient(t, s, "replaced", "host", "host")
		v1 := connectControlTestClient(t, s, "replaced", "v1", "viewer")
		first.ready(t)
		v1.ready(t)
		first.send(t, hostPauseV1(1))
		v1.expectBinary(t, "pause", hostPauseV1(1))

		second := connectControlTestClient(t, s, "replaced", "host", "host")
		second.ready(t)
		v2 := connectControlTestClient(t, s, "replaced", "v2", "viewer")
		v2.expectNoBinary(t, "state of the replaced host", 700*time.Millisecond)
		second.send(t, hostIdle(1))
		v2.expectBinary(t, "the new host's message", hostIdle(1))
	})
}

// (g) A viewer with no control channel, or with a closed one, does not stop
// the delivery to the other viewers.
func TestStreamHostControlSkipsBrokenViewers(t *testing.T) {
	s := newStreamTestServer(newTestAPI())
	host := connectControlTestClient(t, s, "broken", "host", "host")
	joinStreamInOrder(t, s, "broken", []string{"absent"}, []string{"viewer"})
	closed := connectControlTestClient(t, s, "broken", "closed", "viewer")
	live := connectControlTestClient(t, s, "broken", "live", "viewer")
	host.ready(t)
	closed.ready(t)
	live.ready(t)
	if err := closed.control.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	waitFor(t, "the SFU side of the closed channel closes", func() bool {
		closed.peer.pcMu.RLock()
		dc := closed.peer.ControlChannel
		closed.peer.pcMu.RUnlock()
		return dc == nil || dc.ReadyState() != webrtc.DataChannelStateOpen
	})

	host.send(t, hostPauseV1(1))
	host.send(t, hostIdle(1))
	live.expectBinary(t, "pause", hostPauseV1(1))
	live.expectBinary(t, "idle", hostIdle(1))
	waitFor(t, "the dropped counter", func() bool {
		return relayOf(t, s, "broken").ControlHostDropped >= 4
	})
}

// A viewer that stops reading does not make the SFU buffer the host's
// control messages without a bound: a send that would take the viewer's
// control channel over maxSendBufferBytes (2 MiB, as SendMedia) is
// skipped and counted. The other viewer gets every message.
func TestStreamHostControlBoundsAStalledViewer(t *testing.T) {
	s := newStreamTestServer(newTestAPI())
	host := connectControlTestClient(t, s, "stall", "host", "host")
	stalled := connectControlTestClient(t, s, "stall", "stalled", "viewer")
	live := connectControlTestClient(t, s, "stall", "live", "viewer")
	host.ready(t)
	stalled.ready(t)
	live.ready(t)
	stalled.stall.Store(true)

	const shapes = 80 // 80 * 65552 bytes, about 5 MiB
	sent := make([][]byte, shapes)
	for i := range sent {
		sent[i] = hostCursorShape(int32(i), 0, 128, 128, byte(i))
		host.send(t, sent[i])
	}
	for i, m := range sent {
		live.expectBinary(t, "shape "+strconv.Itoa(i), m)
	}
	waitFor(t, "a skipped send to the stalled viewer", func() bool {
		return relayOf(t, s, "stall").ControlHostDropped > 0
	})
	stalled.peer.pcMu.RLock()
	dc := stalled.peer.ControlChannel
	stalled.peer.pcMu.RUnlock()
	if buffered := dc.BufferedAmount(); buffered > maxSendBufferBytes {
		t.Fatalf("the stalled viewer's control channel buffers %d bytes, limit %d", buffered, maxSendBufferBytes)
	}
}

// The replay goes on the channel that opened, once. A replay for a control
// channel that is no longer the viewer's current one sends nothing: it does
// not go to the newer channel, which got its own replay.
func TestStreamReplayForAnOldControlChannelSendsNothing(t *testing.T) {
	s := newStreamTestServer(newTestAPI())
	host := connectControlTestClient(t, s, "two-channels", "host", "host")
	v := connectControlTestClient(t, s, "two-channels", "v", "viewer")
	host.ready(t)
	v.ready(t)
	host.send(t, hostPauseV1(1))
	v.expectBinary(t, "pause", hostPauseV1(1))

	v.peer.pcMu.RLock()
	first := v.peer.ControlChannel
	v.peer.pcMu.RUnlock()

	second := make(chan []byte, 16)
	dc2, err := v.pc.CreateDataChannel("control", nil)
	if err != nil {
		t.Fatalf("second control channel: %v", err)
	}
	dc2.OnMessage(func(msg webrtc.DataChannelMessage) {
		if !msg.IsString {
			second <- msg.Data
		}
	})
	select {
	case got := <-second:
		if !bytes.Equal(got, hostPauseV1(1)) {
			t.Fatalf("second channel replay: got %s", describeControl(got))
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the second control channel got no replay")
	}
	v.peer.pcMu.RLock()
	current := v.peer.ControlChannel
	v.peer.pcMu.RUnlock()
	if current == first {
		t.Fatal("the SFU did not take the second control channel")
	}

	// A late replay for the first channel, as its OnOpen goroutine can run
	// after the second channel opened.
	pc, pcGeneration := v.peer.currentPeerConnection()
	sess, sessionGeneration := v.peer.currentSession()
	sess.(*StreamSession).replayHostControl(v.peer, pc, pcGeneration, sessionGeneration, first)
	select {
	case got := <-second:
		t.Fatalf("the second channel got a second replay: %s", describeControl(got))
	case got := <-v.binary:
		t.Fatalf("the old channel got a second replay: %s", describeControl(got))
	case <-time.After(500 * time.Millisecond):
	}
}
