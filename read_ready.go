package mipstack

import (
	"net"
	"syscall"
)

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
