package mipstack

import (
	"errors"
	"net"
	"sync/atomic"
	"syscall"
	"time"
)

// errTCPActorParked reports that an idle established connection stored its
// state and released its actor goroutine.
var errTCPActorParked = errors.New("mipstack: TCP actor parked")

// tcpIdleParkDelay is how long an established connection must stay completely
// quiet before its actor goroutine parks.
const tcpIdleParkDelay = 50 * time.Millisecond

// tcpParkedActor holds the established state of a parked connection and the
// optional timer that resumes it for its earliest protocol deadline.
type tcpParkedActor struct {
	state *tcpEstablishedState
	timer atomic.Pointer[time.Timer]
}

// tryParkActor releases idle spare buffers and publishes the parked state.
// Inbound queue admission, actor wakes, abort, and stack closure are rechecked
// after publication so a concurrent wakeup either sees the parked state or is
// observed here. It returns false when the actor must keep running.
func (c *TCPConn) tryParkActor(state *tcpEstablishedState, actorTimer *ownedTimer, earliestTimer time.Time) bool {
	c.mu.Lock()
	if c.sendBuffer.size == 0 && c.sendBuffer.spare != nil {
		putPooledBuffer(c.sendBuffer.spare)
		c.sendBuffer.spare = nil
	}
	c.mu.Unlock()

	c.inbound.mu.Lock()
	defer c.inbound.mu.Unlock()
	if c.inbound.closed || c.inbound.head < len(c.inbound.segments) {
		return false
	}
	if c.inbound.spare != nil {
		putPooledBuffer(c.inbound.spare)
		c.inbound.spare = nil
	}
	if state.actorTimerChannel != nil {
		actorTimer.stop()
		state.actorTimerChannel = nil
		state.actorTimerDeadline = time.Time{}
	}
	parked := &tcpParkedActor{state: state}
	c.parked.Store(parked)
	if c.actorWakeFlags.Load() != 0 || c.abortPublished() || c.stackClosed() {
		return !c.parked.CompareAndSwap(parked, nil)
	}
	if !earliestTimer.IsZero() {
		parked.timer.Store(time.AfterFunc(time.Until(earliestTimer), func() { c.unparkFrom(parked) }))
		if c.parked.Load() != parked {
			if timer := parked.timer.Swap(nil); timer != nil {
				timer.Stop()
			}
		}
	}
	return true
}

// abortPublished reports whether abortCh is closed, serialized with
// abortWithReset so it pairs with the parked check that follows publication.
func (c *TCPConn) abortPublished() bool {
	c.abortMu.Lock()
	defer c.abortMu.Unlock()
	select {
	case <-c.abortCh:
		return true
	default:
		return false
	}
}

// stackClosed reports whether the owning stack has started closing.
func (c *TCPConn) stackClosed() bool {
	select {
	case <-c.stack.closeCh:
		return true
	default:
		return false
	}
}

// unpark resumes a parked connection on a fresh actor goroutine.
func (c *TCPConn) unpark() {
	if parked := c.parked.Swap(nil); parked != nil {
		c.resume(parked)
	}
}

// unparkFrom resumes the connection only if parked is still its parked state.
func (c *TCPConn) unparkFrom(parked *tcpParkedActor) {
	if c.parked.CompareAndSwap(parked, nil) {
		c.resume(parked)
	}
}

// resume stops the deadline timer and restarts the established actor.
func (c *TCPConn) resume(parked *tcpParkedActor) {
	if timer := parked.timer.Swap(nil); timer != nil {
		timer.Stop()
	}
	select {
	case c.inbound.notify <- struct{}{}:
	default:
	}
	go c.resumeEstablished(parked.state)
}

// resumeEstablished owns a resumed connection until it parks again or ends.
func (c *TCPConn) resumeEstablished(state *tcpEstablishedState) {
	parked := false
	defer func() { c.leave(parked) }()
	protocolTimer := newOwnedTimer()
	defer protocolTimer.close()
	parked = c.finishUnlessParked(c.establishedState(state, protocolTimer, tcpInitialReceive{}, true))
}

// finishUnlessParked publishes the terminal state of an established actor and
// reports whether it parked instead.
func (c *TCPConn) finishUnlessParked(err error) bool {
	if err == errTCPActorParked {
		return true
	}
	c.finish(err)
	return false
}

// leave releases the connection from the stack when its actor ended rather
// than parked.
func (c *TCPConn) leave(parked bool) {
	if !parked {
		close(c.done)
		c.stack.removeTCP(c)
	}
}

// SetReadReadyCallback installs or clears a callback invoked whenever received
// data, EOF, or a terminal error becomes readable. It runs fn at once when c is
// already readable. fn runs without c.mu held and must return promptly.
func (c *TCPConn) SetReadReadyCallback(fn func()) {
	if fn == nil {
		c.readReady.Store(nil)
		return
	}
	c.readReady.Store(&fn)
	c.mu.Lock()
	ready := c.userClosed || c.readClosed || c.readBuffer.size != 0 || c.readErr != nil || c.terminalErr != nil
	c.mu.Unlock()
	if ready {
		fn()
	}
}

// TryRead reads available received data without blocking. It returns
// syscall.EAGAIN when no data or terminal state is available.
func (c *TCPConn) TryRead(destination []byte) (int, error) {
	c.mu.Lock()
	if c.userClosed || c.readClosed {
		c.mu.Unlock()
		return 0, net.ErrClosed
	}
	if c.readBuffer.size != 0 && len(destination) != 0 {
		n := c.readBuffer.read(destination, len(destination), c.inbound.recyclePayload)
		c.mu.Unlock()
		c.applicationReads.Add(uint64(n))
		c.wakeActor(tcpActorWakeWindow)
		return n, nil
	}
	err := c.readErr
	if err == nil {
		err = c.terminalErr
	}
	c.mu.Unlock()
	if err != nil {
		return 0, err
	}
	return 0, syscall.EAGAIN
}

// fireReadReady invokes the installed read-ready callback, if any.
func (c *TCPConn) fireReadReady() {
	if fn := c.readReady.Load(); fn != nil {
		(*fn)()
	}
}
