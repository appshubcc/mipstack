package mipstack

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"syscall"
	"testing"
	"time"
)

func newReadReadyTCPPair(t *testing.T) (*Stack, *Stack, *TCPConn, *TCPConn) {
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

func TestTCPReadReadyCallbackAndTryRead(t *testing.T) {
	_, _, client, server := newReadReadyTCPPair(t)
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
	if _, err := client.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := readAll("hello"); err != nil {
		t.Fatalf("read first payload: %v", err)
	}
	// Already-readable registration must fire immediately.
	if _, err := client.Write([]byte("world")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for second payload")
	}
	immediate := make(chan struct{}, 1)
	server.SetReadReadyCallback(func() {
		select {
		case immediate <- struct{}{}:
		default:
		}
	})
	select {
	case <-immediate:
	default:
		t.Fatal("SetReadReadyCallback did not fire immediately when readable")
	}
	server.SetReadReadyCallback(func() {
		select {
		case ready <- struct{}{}:
		default:
		}
	})
	if err := readAll("world"); err != nil {
		t.Fatalf("read second payload: %v", err)
	}
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := readAll(""); !errors.Is(err, io.EOF) {
		t.Fatalf("after peer CloseWrite: got %v, want io.EOF", err)
	}
	if err := server.CloseRead(); err != nil {
		t.Fatal(err)
	}
	if n, err := server.TryRead(buffer[:]); n != 0 || !errors.Is(err, net.ErrClosed) {
		t.Fatalf("after CloseRead TryRead = %d, %v", n, err)
	}
	server.SetReadReadyCallback(nil)
}
