package mipstack

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"
)

// startFilteredBridge pumps packets between two stacks through a FIFO delay
// line. filter can drop a packet or choose its one-way delay.
func startFilteredBridge(t *testing.T, first, second *Stack, filter func(fromFirst bool, packet []byte) (time.Duration, bool)) {
	t.Helper()
	type delayed struct {
		packet  []byte
		release time.Time
	}
	done := make(chan struct{}, 4)
	pump := func(source, destination *Stack, fromFirst bool) {
		lines := make(chan delayed, 4096)
		go func() {
			defer func() { done <- struct{}{} }()
			for item := range lines {
				if wait := time.Until(item.release); wait > 0 {
					time.Sleep(wait)
				}
				_, _ = destination.Write([][]byte{item.packet}, 0)
			}
		}()
		defer func() { done <- struct{}{} }()
		defer close(lines)
		mtu, _ := source.MTU()
		buffers := make([][]byte, source.BatchSize())
		for index := range buffers {
			buffers[index] = make([]byte, mtu)
		}
		sizes := make([]int, len(buffers))
		var last time.Time
		for {
			count, err := source.Read(buffers, sizes, 0)
			if err != nil {
				return
			}
			for index := 0; index < count; index++ {
				packet := buffers[index][:sizes[index]]
				delay, deliver := filter(fromFirst, packet)
				if !deliver {
					continue
				}
				release := time.Now().Add(delay)
				if release.Before(last) {
					release = last
				}
				last = release
				lines <- delayed{packet: append([]byte(nil), packet...), release: release}
			}
		}
	}
	go pump(first, second, true)
	go pump(second, first, false)
	t.Cleanup(func() {
		_ = first.Close()
		_ = second.Close()
		for index := 0; index < 4; index++ {
			<-done
		}
	})
}

// ipv4TCPSegmentInfo returns the sequence number, payload length, and flags
// of an IPv4 TCP packet.
func ipv4TCPSegmentInfo(packet []byte) (sequence uint32, payload int, flags uint8, ok bool) {
	if len(packet) < 20 || packet[0]>>4 != 4 || packet[9] != uint8(ProtocolTCP) {
		return 0, 0, 0, false
	}
	headerSize := int(packet[0]&0x0f) * 4
	total := int(binary.BigEndian.Uint16(packet[2:4]))
	if total > len(packet) || total < headerSize+tcpHeaderSize {
		return 0, 0, 0, false
	}
	segment := packet[headerSize:total]
	offset := int(segment[12]>>4) * 4
	if offset < tcpHeaderSize || offset > len(segment) {
		return 0, 0, 0, false
	}
	return binary.BigEndian.Uint32(segment[4:8]), len(segment) - offset, segment[13], true
}

// TestTCPRTORecoveryWithoutNewData drops a transmitted tail and its tail-loss
// probe, seen as a dropped retransmission, after the application has no more
// data to send, with and without a FIN, so the sender learns of the loss only
// from an RTO and F-RTO has no new data to probe with. The path delay
// disappears with the loss, as when a queue drains, so each retransmission is
// acknowledged sooner than the minimum RTT measured under load and RACK cannot
// use it. Recovery must still continue on the returning ACKs instead of
// releasing one range per backed-off timeout.
func TestTCPRTORecoveryWithoutNewData(t *testing.T) {
	for _, closeWrite := range []bool{true, false} {
		name := "open"
		if closeWrite {
			name = "fin"
		}
		t.Run(name, func(t *testing.T) {
			clientAddress := netip.MustParseAddr("198.51.100.1")
			serverAddress := netip.MustParseAddr("198.51.100.2")
			clientStack, serverStack := newStackPair(t, clientAddress, serverAddress, 1500)
			const (
				total       = 256 << 10
				tail        = 32 << 10
				blackout    = 150 * time.Millisecond
				loadedDelay = 20 * time.Millisecond
			)
			var mu sync.Mutex
			var base uint32
			var blackoutStart time.Time
			haveBase, probeDropped := false, false
			transmitted := make(map[uint32]bool)
			startFilteredBridge(t, clientStack, serverStack, func(fromFirst bool, packet []byte) (time.Duration, bool) {
				mu.Lock()
				defer mu.Unlock()
				delay := loadedDelay
				if !blackoutStart.IsZero() {
					delay = 0
				}
				if !fromFirst {
					return delay, true
				}
				sequence, payload, flags, ok := ipv4TCPSegmentInfo(packet)
				if !ok || payload == 0 && flags&TCPFlagFIN == 0 {
					return delay, true
				}
				if !haveBase {
					base, haveBase = sequence, true
				}
				if sequence-base < total-tail {
					return delay, true
				}
				if blackoutStart.IsZero() {
					blackoutStart = time.Now()
				}
				if time.Since(blackoutStart) >= blackout {
					return 0, true
				}
				probeDropped = probeDropped || transmitted[sequence]
				transmitted[sequence] = true
				return 0, false
			})

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			listener, err := serverStack.ListenTCP(ctx, "tcp4", netip.AddrPortFrom(serverAddress, 8080))
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			accepted := make(chan net.Conn, 1)
			go func() {
				conn, _ := listener.Accept()
				accepted <- conn
			}()
			client, err := clientStack.DialTCP(ctx, "tcp4", netip.AddrPortFrom(clientAddress, 0), netip.AddrPortFrom(serverAddress, 8080))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			server := <-accepted
			if server == nil {
				t.Fatal("accept failed")
			}
			defer server.Close()

			payload := bytes.Repeat([]byte("0123456789abcdef"), total/16)
			go func() {
				_, _ = client.Write(payload)
				if closeWrite {
					_ = client.(*TCPConn).CloseWrite()
				}
			}()
			_ = server.SetReadDeadline(time.Now().Add(20 * time.Second))
			received := make([]byte, total)
			_, err = io.ReadFull(server, received)
			if err == nil && closeWrite {
				_, err = server.Read(make([]byte, 1))
				if err == io.EOF {
					err = nil
				} else if err == nil {
					err = errors.New("data after FIN")
				}
			}
			mu.Lock()
			started, probed := blackoutStart, probeDropped
			mu.Unlock()
			info := client.(*TCPConn).Info()
			if started.IsZero() {
				t.Fatalf("tail was never transmitted: %v", err)
			}
			elapsed := time.Since(started)
			if err != nil || !bytes.Equal(received, payload) {
				t.Fatalf("server read failed: %v, %v after the blackout began; client %+v", err, elapsed, info)
			}
			if !probed {
				t.Fatal("no retransmission was dropped during the blackout, so recovery did not depend on an RTO")
			}
			if elapsed > 2*time.Second {
				t.Fatalf("tail recovered %v after the blackout began with %d retransmissions; recovery waited for backed-off timeouts", elapsed, info.Retransmissions)
			}
			t.Logf("tail recovered %v after the blackout began with %d retransmissions", elapsed, info.Retransmissions)
		})
	}
}
