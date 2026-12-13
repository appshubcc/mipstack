package mipstack

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"
)

func newIdleTCPPair(t *testing.T) (*Stack, *Stack, *TCPConn, *TCPConn) {
	t.Helper()
	clientAddr := netip.MustParseAddr("198.51.100.1")
	serverAddr := netip.MustParseAddr("198.51.100.2")
	clientStack, serverStack := newStackPair(t, clientAddr, serverAddr, 1500)
	_ = newStackBridge(t, clientStack, serverStack)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	listener, err := serverStack.ListenTCP(ctx, "tcp4", netip.AddrPortFrom(serverAddr, 8080))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, _ := listener.Accept()
		accepted <- conn
	}()
	client, err := clientStack.DialTCP(ctx, "tcp4", netip.AddrPortFrom(clientAddr, 0), netip.AddrPortFrom(serverAddr, 8080))
	if err != nil {
		t.Fatal(err)
	}
	server := <-accepted
	if server == nil {
		t.Fatal("accept failed")
	}
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return clientStack, serverStack, client.(*TCPConn), server.(*TCPConn)
}

func waitParked(t *testing.T, connections ...*TCPConn) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		parked := true
		for _, connection := range connections {
			parked = parked && connection.parked.Load() != nil
		}
		if parked {
			return
		}
	}
	t.Fatal("connections did not park")
}

func waitActorDone(t *testing.T, connection *TCPConn, within time.Duration) {
	t.Helper()
	select {
	case <-connection.done:
	case <-time.After(within):
		t.Fatalf("actor did not finish within %v", within)
	}
	connection.stack.mu.Lock()
	registered := connection.stack.tcp[connection.key] == connection
	connection.stack.mu.Unlock()
	if registered {
		t.Fatal("finished connection is still registered")
	}
}

func TestTCPIdleActorParkUnparkAndReadReady(t *testing.T) {
	_, _, client, server := newIdleTCPPair(t)
	waitParked(t, client, server)
	var buffer [64]byte
	if n, err := server.TryRead(buffer[:]); n != 0 || !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("empty TryRead = %d, %v", n, err)
	}
	ready := make(chan struct{}, 8)
	server.SetReadReadyCallback(func() {
		select {
		case ready <- struct{}{}:
		default:
		}
	})
	readAll := func(want string) error {
		var got []byte
		for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
			n, err := server.TryRead(buffer[:])
			got = append(got, buffer[:n]...)
			if err != nil && !errors.Is(err, syscall.EAGAIN) {
				return err
			}
			if want != "" && string(got) == want {
				return nil
			}
			select {
			case <-ready:
			case <-time.After(100 * time.Millisecond):
			}
		}
		return errors.New("timed out")
	}
	if _, err := client.Write([]byte("wake-from-parked")); err != nil {
		t.Fatal(err)
	}
	if err := readAll("wake-from-parked"); err != nil {
		t.Fatal(err)
	}
	if _, err := server.Write([]byte("reply")); err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
	reply := make([]byte, 5)
	if _, err := io.ReadFull(client, reply); err != nil || string(reply) != "reply" {
		t.Fatalf("client read = %q, %v", reply, err)
	}
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := readAll(""); !errors.Is(err, io.EOF) {
		t.Fatalf("TryRead after peer FIN = %v, want EOF", err)
	}
}

func TestTCPIdleActorAbortWhileParked(t *testing.T) {
	_, _, client, server := newIdleTCPPair(t)
	waitParked(t, client, server)
	client.abort(net.ErrClosed)
	waitActorDone(t, client, 2*time.Second)
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := server.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("peer read after parked abort = %v, want reset", err)
	}
}

func TestTCPIdleActorStackCloseWhileParked(t *testing.T) {
	clientStack, _, client, server := newIdleTCPPair(t)
	waitParked(t, client, server)
	if err := clientStack.Close(); err != nil {
		t.Fatal(err)
	}
	waitActorDone(t, client, 2*time.Second)
}

func TestTCPIdleActorKeepAliveWhileParked(t *testing.T) {
	_, serverStack, client, server := newIdleTCPPair(t)
	if err := client.SetKeepAliveConfig(KeepAliveConfig{Idle: 300 * time.Millisecond, Interval: 150 * time.Millisecond, Count: 2}); err != nil {
		t.Fatal(err)
	}
	if err := client.SetKeepAlive(true); err != nil {
		t.Fatal(err)
	}
	waitParked(t, client, server)
	time.Sleep(1200 * time.Millisecond)
	select {
	case <-client.done:
		t.Fatal("connection with answered keepalives ended")
	default:
	}
	waitParked(t, client)
	if _, err := client.Write([]byte("alive")); err != nil {
		t.Fatal(err)
	}
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	got := make([]byte, 5)
	if _, err := io.ReadFull(server, got); err != nil || string(got) != "alive" {
		t.Fatalf("server read = %q, %v", got, err)
	}
	waitParked(t, client)
	if err := serverStack.Close(); err != nil {
		t.Fatal(err)
	}
	waitActorDone(t, client, 4*time.Second)
}

func TestTCPIdleActorConcurrentWakes(t *testing.T) {
	_, _, client, server := newIdleTCPPair(t)
	waitParked(t, client, server)
	var payload bytes.Buffer
	for round := 0; round < 40; round++ {
		payload.Write(bytes.Repeat([]byte{byte(round)}, 100+round*37))
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(3 * time.Millisecond):
				_, _ = client.Info(), server.Info()
			}
		}
	}()
	go func() {
		defer wg.Done()
		data := payload.Bytes()
		for round, offset := 0, 0; round < 40; round++ {
			size := 100 + round*37
			if _, err := client.Write(data[offset : offset+size]); err != nil {
				t.Error(err)
				return
			}
			offset += size
			time.Sleep(time.Duration(round%4) * 30 * time.Millisecond)
		}
	}()
	received := make([]byte, payload.Len())
	_ = server.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, err := io.ReadFull(server, received)
	close(stop)
	wg.Wait()
	if err != nil || !bytes.Equal(received, payload.Bytes()) {
		t.Fatalf("payload across park cycles: %v", err)
	}
	waitParked(t, client, server)
}
