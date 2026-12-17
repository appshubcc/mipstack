package mipstack

import (
	"bytes"
	"errors"
	"net/netip"
	"syscall"
	"testing"
)

// maskOutputIDs clears fields that differ only because they come from a
// counter: the IPv4 identification and header checksum, and the IPv6
// fragment identification.
func maskOutputIDs(packet []byte) []byte {
	packet = append([]byte(nil), packet...)
	if len(packet) >= 20 && packet[0]>>4 == 4 {
		packet[4], packet[5], packet[10], packet[11] = 0, 0, 0, 0
	} else if len(packet) >= 48 && packet[6] == 44 {
		packet[44], packet[45], packet[46], packet[47] = 0, 0, 0, 0
	}
	return packet
}

func TestUDPForwarderReplyBatchMatchesReplyFrom(t *testing.T) {
	for _, test := range []struct {
		name          string
		local, remote netip.Addr
		target        netip.Addr
	}{
		{"IPv4", netip.MustParseAddr("192.0.2.156"), netip.MustParseAddr("192.0.2.157"), netip.MustParseAddr("198.51.100.156")},
		{"IPv6", netip.MustParseAddr("2001:db8::156"), netip.MustParseAddr("2001:db8::157"), netip.MustParseAddr("2001:db8:1::156")},
	} {
		t.Run(test.name, func(t *testing.T) {
			stack := newForwarderTestStack(t, test.local, true)
			forwarder, err := NewUDPForwarder(stack, UDPForwarderOptions{StatelessHandler: func(ForwarderFlow, []byte) {}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer forwarder.Close()
			flow := ForwarderFlow{Source: netip.AddrPortFrom(test.remote, 55156), Destination: netip.AddrPortFrom(test.target, 443)}
			var payloads [][]byte
			// 2000 bytes needs source fragmentation at MTU 1400.
			for i, size := range []int{1, 1300, 0, 2000, 1300, 5, 700} {
				payloads = append(payloads, bytes.Repeat([]byte{byte(i + 1)}, size))
			}

			for _, payload := range payloads {
				if _, err = forwarder.ReplyFrom(flow, payload, flow.Destination); err != nil {
					t.Fatal(err)
				}
			}
			count := stack.outbound.len()
			var want [][]byte
			for i := 0; i < count; i++ {
				want = append(want, maskOutputIDs(readForwarderTestPacket(t, stack)))
			}

			n, err := forwarder.ReplyBatchFrom(flow, payloads, flow.Destination)
			if n != len(payloads) || err != nil {
				t.Fatalf("ReplyBatchFrom = %d, %v", n, err)
			}
			if got := stack.outbound.len(); got != count {
				t.Fatalf("batch queued %d packets, want %d", got, count)
			}
			for i := 0; i < count; i++ {
				if got := maskOutputIDs(readForwarderTestPacket(t, stack)); !bytes.Equal(got, want[i]) {
					t.Fatalf("packet %d differs:\n got %x\nwant %x", i, got, want[i])
				}
			}
			if info := forwarder.Info(); info.Replies != uint64(2*len(payloads)) || info.ReplyErrors != 0 {
				t.Fatalf("reply diagnostics = %+v", info)
			}

			if err = forwarder.Close(); err != nil {
				t.Fatal(err)
			}
			if n, err = forwarder.ReplyBatchFrom(flow, payloads, flow.Destination); n != 0 || err == nil {
				t.Fatalf("ReplyBatchFrom after Close = %d, %v", n, err)
			}
		})
	}
}

func TestUDPForwarderReplyBatchOverload(t *testing.T) {
	stack := newForwarderTestStack(t, netip.MustParseAddr("192.0.2.156"), true)
	forwarder, err := NewUDPForwarder(stack, UDPForwarderOptions{StatelessHandler: func(ForwarderFlow, []byte) {}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer forwarder.Close()
	flow := ForwarderFlow{Source: netip.MustParseAddrPort("192.0.2.157:5000"), Destination: netip.MustParseAddrPort("198.51.100.156:53")}
	payloads := make([][]byte, 1000)
	for i := range payloads {
		payloads[i] = []byte{byte(i), byte(i >> 8)}
	}
	// Far more than the queue holds: the excess is dropped, never an error.
	if n, err := forwarder.ReplyBatchFrom(flow, payloads, flow.Destination); n != len(payloads) || err != nil {
		t.Fatalf("ReplyBatchFrom = %d, %v", n, err)
	}
	queued := stack.outbound.len()
	if queued == 0 || queued >= len(payloads) {
		t.Fatalf("queued %d of %d", queued, len(payloads))
	}
	for i := 0; i < queued; i++ {
		readForwarderTestPacket(t, stack)
	}
}

func TestUDPForwarderReplyBatchPublishesBeforeReplace(t *testing.T) {
	stack := newForwarderTestStack(t, netip.MustParseAddr("192.0.2.156"), true)
	forwarder, err := NewUDPForwarder(stack, UDPForwarderOptions{StatelessHandler: func(ForwarderFlow, []byte) {}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer forwarder.Close()

	const freeSlots = 4
	var held []uint16
	for {
		slot, ok := stack.outbound.tryReserve()
		if !ok {
			break
		}
		held = append(held, slot)
	}
	if len(held) <= freeSlots {
		t.Fatalf("unexpected outbound capacity: %d", len(held))
	}
	for _, slot := range held[len(held)-freeSlots:] {
		stack.outbound.releaseReserved(slot)
	}
	held = held[:len(held)-freeSlots]
	defer func() {
		for _, slot := range held {
			stack.outbound.releaseReserved(slot)
		}
	}()

	flow := ForwarderFlow{Source: netip.MustParseAddrPort("192.0.2.157:5000"), Destination: netip.MustParseAddrPort("198.51.100.156:53")}
	payloads := make([][]byte, 10)
	for i := range payloads {
		payloads[i] = []byte{byte(i), 0xaa}
	}

	n, err := forwarder.ReplyBatchFrom(flow, payloads, flow.Destination)
	if n != len(payloads) || err != nil {
		t.Fatalf("ReplyBatchFrom = %d, %v", n, err)
	}
	if got := stack.outbound.len(); got != freeSlots {
		t.Fatalf("queued = %d, want %d", got, freeSlots)
	}
	for want := len(payloads) - freeSlots; want < len(payloads); want++ {
		pkt := readForwarderTestPacket(t, stack)
		gotPayload := pkt[28:]
		if !bytes.Equal(gotPayload, payloads[want]) {
			t.Fatalf("payload = %x, want %x", gotPayload, payloads[want])
		}
	}
}

func TestUDPForwarderReplyBatchAcceptedCountOnErrorAndClose(t *testing.T) {
	flow := ForwarderFlow{Source: netip.MustParseAddrPort("192.0.2.157:5000"), Destination: netip.MustParseAddrPort("198.51.100.156:53")}
	oversize := make([]byte, 70000)

	t.Run("PartialBeforeValidationError", func(t *testing.T) {
		stack := newForwarderTestStack(t, netip.MustParseAddr("192.0.2.156"), true)
		forwarder, err := NewUDPForwarder(stack, UDPForwarderOptions{StatelessHandler: func(ForwarderFlow, []byte) {}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer forwarder.Close()

		payloads := [][]byte{{1}, {2}, oversize, {4}}
		n, err := forwarder.ReplyBatchFrom(flow, payloads, flow.Destination)
		if n != 2 || !errors.Is(err, syscall.EMSGSIZE) {
			t.Fatalf("ReplyBatchFrom = %d, %v, want 2, EMSGSIZE", n, err)
		}
		if info := forwarder.Info(); info.Replies != 2 || info.ReplyErrors != 1 {
			t.Fatalf("reply diagnostics = %+v", info)
		}
	})

	t.Run("QueueClosedDropsUnpublishedBatch", func(t *testing.T) {
		stack := newForwarderTestStack(t, netip.MustParseAddr("192.0.2.156"), true)
		forwarder, err := NewUDPForwarder(stack, UDPForwarderOptions{StatelessHandler: func(ForwarderFlow, []byte) {}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer forwarder.Close()
		stack.outbound.closed.Store(true)
		payloads := [][]byte{{1}, {2}, {3}, {4}}
		n, err := forwarder.ReplyBatchFrom(flow, payloads, flow.Destination)
		if n != 0 || !errors.Is(err, ErrClosed) {
			t.Fatalf("ReplyBatchFrom = %d, %v, want 0, ErrClosed", n, err)
		}
		if info := forwarder.Info(); info.Replies != 0 || info.ReplyErrors != 1 {
			t.Fatalf("reply diagnostics = %+v", info)
		}
	})

	t.Run("QueueClosedBeforeValidationError", func(t *testing.T) {
		stack := newForwarderTestStack(t, netip.MustParseAddr("192.0.2.156"), true)
		forwarder, err := NewUDPForwarder(stack, UDPForwarderOptions{StatelessHandler: func(ForwarderFlow, []byte) {}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer forwarder.Close()
		stack.outbound.closed.Store(true)
		payloads := [][]byte{{1}, {2}, oversize}
		n, err := forwarder.ReplyBatchFrom(flow, payloads, flow.Destination)
		if n != 0 || !errors.Is(err, ErrClosed) {
			t.Fatalf("ReplyBatchFrom = %d, %v, want 0, ErrClosed", n, err)
		}
		if info := forwarder.Info(); info.Replies != 0 || info.ReplyErrors != 1 {
			t.Fatalf("reply diagnostics = %+v", info)
		}
	})
}
