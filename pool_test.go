package mipstack

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"testing"
)

func TestPooledBufferClasses(t *testing.T) {
	for _, test := range []struct {
		size, class int
	}{
		{0, 2048}, {1, 2048}, {2048, 2048}, {2049, 4096}, {8192, 8192}, {8193, 9000},
		{9000, 9000}, {9001, 16384}, {65536, 65536}, {65537, 0},
	} {
		if got := pooledBufferClass(test.size); got != test.class {
			t.Fatalf("pooledBufferClass(%d) = %d, want %d", test.size, got, test.class)
		}
	}
	for _, capacity := range []int{2048, 4096, 8192, 9000, 16384, 32768, 65536} {
		if !isPooledCap(capacity) {
			t.Fatalf("isPooledCap(%d) = false", capacity)
		}
	}
	for _, capacity := range []int{0, 1, 2047, 3000, 65537} {
		if isPooledCap(capacity) {
			t.Fatalf("isPooledCap(%d) = true", capacity)
		}
	}
	if buffer := getPooledBuffer(8960); len(buffer) != 8960 || cap(buffer) != 9000 {
		t.Fatalf("getPooledBuffer(8960) = len %d cap %d", len(buffer), cap(buffer))
	}
	if buffer := getPooledBufferCapped(5000, 6000); len(buffer) != 5000 || cap(buffer) != 5000 {
		t.Fatalf("capped pooled buffer = len %d cap %d, want exact allocation", len(buffer), cap(buffer))
	}
	if buffer := getPooledBuffer(70000); len(buffer) != 70000 || cap(buffer) != 70000 {
		t.Fatalf("oversized pooled buffer = len %d cap %d", len(buffer), cap(buffer))
	}
	putPooledBuffer(nil)
	putPooledBuffer(make([]byte, 3000))
}

func TestRetainTCPPayloadPooledOwner(t *testing.T) {
	owner := getPooledBuffer(3000)
	if retained := retainTCPPayload(owner, owner); &retained[0] != &owner[0] || cap(retained) != 4096 {
		t.Fatalf("half-full pooled owner was not adopted: cap %d", cap(retained))
	}
	sparse := getPooledBuffer(64)[:64:2048]
	retained := retainTCPPayload(sparse, sparse)
	if &retained[0] == &sparse[0] || cap(retained) != len(sparse) {
		t.Fatal("sparse pooled owner was adopted")
	}
	retained = retainTCPPayload(owner[1:], owner)
	if &retained[0] == &owner[1] || cap(retained) != len(owner)-1 {
		t.Fatal("pooled owner suffix was adopted")
	}
	exact := make([]byte, 100)
	if retained = retainTCPPayload(exact, exact); &retained[0] != &exact[0] || cap(retained) != 100 {
		t.Fatal("exact owner was not adopted")
	}
}

func TestTCPSegmentQueueEnqueueCopyOwnership(t *testing.T) {
	queue := newTCPSegmentQueue()
	for _, test := range []struct {
		size, capacity int
	}{
		{100, 100},
		{1500, 2048},
		{8960, 9000},
	} {
		if !queue.enqueueCopy(tcpSegment{}, make([]byte, test.size)) {
			t.Fatalf("enqueueCopy(%d) rejected", test.size)
		}
		segment, ok := queue.dequeue()
		if !ok || len(segment.payload) != test.size || cap(segment.payload) != test.capacity {
			t.Fatalf("enqueueCopy(%d) payload len %d cap %d, want cap %d", test.size, len(segment.payload), cap(segment.payload), test.capacity)
		}
		if retained := retainTCPPayload(segment.payload, segment.payload); &retained[0] != &segment.payload[0] {
			t.Fatalf("enqueueCopy(%d) payload was not adoptable", test.size)
		}
	}
	queue.recyclePayload(make([]byte, 0, 1000))
	if !queue.enqueueCopy(tcpSegment{}, make([]byte, 500)) {
		t.Fatal("enqueueCopy with spare rejected")
	}
	segment, _ := queue.dequeue()
	if cap(segment.payload) != len(segment.payload) || queue.spare != nil {
		t.Fatalf("spare-backed payload cap %d len %d", cap(segment.payload), len(segment.payload))
	}
	queue.recyclePayload(getPooledBuffer(1500)[:0])
	queue.recyclePayload(make([]byte, 0, 1000))
	if cap(queue.spare) != 2048 {
		t.Fatalf("recycled spare cap = %d, want 2048", cap(queue.spare))
	}
}

func TestTCPReadBufferRecyclesCompleteOwner(t *testing.T) {
	owner := getPooledBuffer(3000)
	for index := range owner {
		owner[index] = byte(index)
	}
	var buffer tcpReadBuffer
	buffer.append(owner)
	var recycled [][]byte
	recycle := func(payload []byte) { recycled = append(recycled, payload) }
	destination := make([]byte, 1000)
	if n := buffer.read(destination, len(destination), recycle); n != 1000 || len(recycled) != 0 || buffer.headOffset != 1000 {
		t.Fatalf("partial read = %d recycled %d offset %d", n, len(recycled), buffer.headOffset)
	}
	if destination[999] != byte(999%256) {
		t.Fatal("partial read returned wrong bytes")
	}
	destination = make([]byte, 4096)
	if n := buffer.read(destination, len(destination), recycle); n != 2000 || destination[0] != byte(1000%256) {
		t.Fatalf("final read = %d first %d", n, destination[0])
	}
	if len(recycled) != 1 || &recycled[0][0] != &owner[0] || cap(recycled[0]) != 4096 {
		t.Fatal("complete owner was not recycled with its pooled capacity")
	}
	if buffer.size != 0 || buffer.head != 0 || buffer.headOffset != 0 {
		t.Fatalf("drained buffer = size %d head %d offset %d", buffer.size, buffer.head, buffer.headOffset)
	}
}

func TestTCPReadBufferPartialTakeRecyclesOnlyTail(t *testing.T) {
	owner := getPooledBuffer(3000)
	for index := range owner {
		owner[index] = byte(index)
	}
	var buffer tcpReadBuffer
	buffer.append(owner)
	var recycled [][]byte
	recycle := func(payload []byte) { recycled = append(recycled, payload) }

	destination := make([]byte, 1000)
	if n := buffer.read(destination, len(destination), recycle); n != 1000 {
		t.Fatalf("partial read = %d", n)
	}
	taken, complete := buffer.take(500)
	if len(taken) != 500 || complete || taken[0] != byte(1000%256) {
		t.Fatalf("offset take = len %d complete %v", len(taken), complete)
	}
	tail := make([]byte, 4096)
	if n := buffer.read(tail, 200, recycle); n != 200 || tail[0] != byte(1500%256) {
		t.Fatalf("mid read = %d first %d", n, tail[0])
	}
	if n := buffer.read(tail, len(tail), recycle); n != 1300 || tail[0] != byte(1700%256) {
		t.Fatalf("final read = %d first %d", n, tail[0])
	}
	if len(recycled) != 1 || &recycled[0][0] != &owner[1500] {
		t.Fatal("recycled storage does not start after the taken prefix")
	}
	if buffer.size != 0 || buffer.head != 0 || buffer.headOffset != 0 {
		t.Fatalf("drained buffer = size %d head %d offset %d", buffer.size, buffer.head, buffer.headOffset)
	}
}

func TestTCPSendBufferPooledChunks(t *testing.T) {
	var buffer tcpSendBuffer
	buffer.append(make([]byte, 3000))
	buffer.append(make([]byte, 20000))
	if len(buffer.chunks) != 2 || cap(buffer.chunks[0].storage) != 4096 || cap(buffer.chunks[1].storage) != 32768 {
		t.Fatalf("send chunks = %d", len(buffer.chunks))
	}
	var view tcpPayloadView
	if total := buffer.view(0, 23000, &view); total != 23000 || view.size != 23000 || view.count != 2 {
		t.Fatalf("view = total %d size %d count %d", total, view.size, view.count)
	}
	buffer.acknowledge(23000)
	if len(buffer.chunks) != 0 || buffer.size != 0 {
		t.Fatalf("acknowledged buffer = chunks %d size %d", len(buffer.chunks), buffer.size)
	}
	buffer.append(make([]byte, 100))
	buffer.release()
	if buffer.chunks != nil || buffer.spare != nil || buffer.size != 0 {
		t.Fatal("release kept send storage")
	}
}

func TestPacketDeviceConsume(t *testing.T) {
	stack, err := New(Config{LocalAddresses: []netip.Prefix{netip.MustParsePrefix("192.0.2.41/24")}, MTU: 9000})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stack.Consume(1, func([]byte) error { return nil }); err == nil {
		t.Fatal("Consume succeeded before Start")
	}
	if err = stack.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stack.Close() })
	connection, err := stack.ListenUDP(context.Background(), "udp4", netip.MustParseAddrPort("192.0.2.41:5300"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	remote := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("192.0.2.42:5300"))
	sizes := []int{1, 4000, 8000, 2}
	for _, size := range sizes {
		payload := make([]byte, size)
		payload[0] = byte(size)
		if _, err = connection.WriteTo(payload, remote); err != nil {
			t.Fatal(err)
		}
	}
	var seen []int
	consume := func(packet []byte) error {
		parsed, ok := parseIPPacket(packet, false)
		if !ok {
			t.Fatalf("consumed invalid packet %x", packet)
		}
		seen = append(seen, len(parsed.payload)-udpHeaderSize)
		return nil
	}
	if count, err := stack.Consume(2, consume); count != 2 || err != nil {
		t.Fatalf("Consume(2) = %d, %v", count, err)
	}
	stop := errors.New("stop")
	count, err := stack.Consume(0, func(packet []byte) error {
		_ = consume(packet)
		return stop
	})
	if count != 1 || !errors.Is(err, stop) {
		t.Fatalf("Consume error = %d, %v", count, err)
	}
	if count, err = stack.Consume(0, consume); count != 1 || err != nil {
		t.Fatalf("Consume(0) = %d, %v", count, err)
	}
	if len(seen) != len(sizes) {
		t.Fatalf("consumed %v, want %v", seen, sizes)
	}
	for index := range sizes {
		if seen[index] != sizes[index] {
			t.Fatalf("consumed %v, want %v", seen, sizes)
		}
	}
	if slots := len(stack.outbound.free); slots != cap(stack.outbound.free) {
		t.Fatalf("free output slots = %d, want %d", slots, cap(stack.outbound.free))
	}
	if cache := stack.largeBuffers.Load(); cache == nil || len(cache.buffers) != 2 {
		t.Fatal("Consume did not return large output buffers")
	}
	_ = stack.Close()
	if _, err = stack.Consume(1, consume); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Consume after Close = %v", err)
	}
}
