package mipstack

import (
	"encoding/binary"
	"net/netip"
	"syscall"
)

// udpReplyBatchSize bounds the queue slots one batch holds before publishing.
const udpReplyBatchSize = 64

// ReplyBatchFrom sends datagrams to flow.Source in order, each from source,
// as ReplyFrom would one at a time. Validation and routing run once per call
// and each run of up to 64 datagrams enters the output queue under one lock.
// It stops at the first error and returns how many datagrams were accepted;
// as with ReplyFrom, output congestion drops datagrams without an error.
func (f *UDPForwarder) ReplyBatchFrom(flow ForwarderFlow, payloads [][]byte, source netip.AddrPort) (int, error) {
	if len(payloads) == 0 {
		return 0, nil
	}
	if err := f.validateDestination(flow.Destination.Addr()); err != nil {
		f.replyErrors.Add(1)
		return 0, err
	}
	validated, err := validateUDPForwarderReply(flow, nil, source)
	if err != nil {
		f.replyErrors.Add(1)
		return 0, err
	}
	n, err := f.replyUDPFlowBatch(flow, payloads, validated)
	f.replies.Add(uint64(n))
	if err != nil {
		f.replyErrors.Add(1)
	}
	return n, err
}

// replyUDPFlowBatch is replyUDPFlow for consecutive datagrams of one flow.
func (f *forwarderRuntime) replyUDPFlowBatch(flow ForwarderFlow, payloads [][]byte, source netip.AddrPort) (int, error) {
	local, remote := flow.Destination, flow.Source
	state := f.stack.network.Load()
	if !state.acceptsInboundDestination(local.Addr()) {
		return 0, syscall.EADDRNOTAVAIL
	}
	if _, routed := state.routeFor(remote.Addr()); !routed {
		return 0, syscall.ENETUNREACH
	}
	defaults := state.udpDefaults.DatagramSocketDefaults
	options := ipPacketOptions{
		hopLimit: byte(defaults.HopLimit), trafficClass: defaults.TrafficClass,
		flowLabel: defaults.FlowLabel, flowLabelSet: defaults.FlowLabel != 0,
	}
	return f.stack.writeBestEffortUDPBatch(source.Addr(), remote.Addr(), source.Port(), remote.Port(), payloads, options, defaults.PathMTUDiscovery)
}

// writeBestEffortUDPBatch queues datagrams of one flow without waiting for
// device capacity, with the same per-datagram semantics as
// writeBestEffortUDPDatagram. Datagrams that need source fragmentation go
// through that function after the pending run is published, so order holds.
func (s *Stack) writeBestEffortUDPBatch(source, target netip.Addr, sourcePort, targetPort uint16, payloads [][]byte, options ipPacketOptions, pathMTUDiscovery PathMTUDiscovery) (int, error) {
	ipv6 := source.Is6()
	mtu, fragmentation := s.pathMTUOutputPolicy(target, pathMTUDiscovery)
	if ipv6 && !options.flowLabelSet {
		options.flowLabel = s.automaticTransportFlowLabel(source, target, ProtocolUDP, sourcePort, targetPort)
		options.flowLabelSet = true
	}
	queue, loopback := s.outputQueueFor(target)
	var ports [4]byte
	binary.BigEndian.PutUint16(ports[0:2], sourcePort)
	binary.BigEndian.PutUint16(ports[2:4], targetPort)
	key := queue.ipFlowKey(source, target, ProtocolUDP, options.flowLabel, ports[:])

	var pendingStorage [udpReplyBatchSize]packetQueueEntry
	pending := pendingStorage[:0]
	accepted := 0
	publish := func() error {
		count := len(pending)
		if count == 0 {
			return nil
		}
		published := queue.publishReservedBatch(pending, key)
		pending = pending[:0]
		if !published {
			return ErrClosed
		}
		accepted += count
		for i := 0; i < count; i++ {
			s.recordOutput(loopback)
		}
		return nil
	}

	for _, payload := range payloads {
		if err := validateUDPForwarderReplyPayload(ipv6, payload); err != nil {
			if publishErr := publish(); publishErr != nil {
				return accepted, publishErr
			}
			return accepted, err
		}
		udpSize := udpHeaderSize + len(payload)
		ipSize := ipHeaderSize(source, target, udpSize)
		if ipSize == 0 || ipSize+udpSize > mtu {
			if err := publish(); err != nil {
				return accepted, err
			}
			if err := s.writeBestEffortUDPDatagram(source, target, sourcePort, targetPort, payload, options, pathMTUDiscovery); err != nil {
				return accepted, err
			}
			accepted++
			continue
		}
		var identification uint16
		if source.Is4() && fragmentation.requiresIPv4ID() {
			identification = uint16(s.ipv4ID.Add(1))
		}
		slot, err := s.tryReservePacket(queue)
		if err == ErrResourceLimit && len(pending) > 0 {
			if publishErr := publish(); publishErr != nil {
				return accepted, publishErr
			}
			slot, err = s.tryReservePacket(queue)
		}
		if err == ErrResourceLimit {
			slot, err = s.replaceBestEffortPacket(queue)
		}
		if err != nil {
			if err == ErrResourceLimit {
				accepted++
				continue
			}
			if publishErr := publish(); publishErr != nil {
				return accepted, publishErr
			}
			return accepted, err
		}
		packetSize := ipSize + udpSize
		var packet []byte
		var reusable bool
		if packetSize <= packetReusableBufferLimit {
			packet, reusable = queue.acquireBuffer(packetSize)
		} else {
			packet, reusable = s.acquireLargeOutputBuffer(packetSize)
		}
		if !marshalIPHeader(packet, source, target, ProtocolUDP, identification, fragmentation.dontFragment, options) {
			s.releaseOutputBuffer(queue, packet, reusable)
			queue.releaseReserved(slot)
			if publishErr := publish(); publishErr != nil {
				return accepted, publishErr
			}
			return accepted, syscall.EMSGSIZE
		}
		marshalUDPDatagram(packet[ipSize:], source, target, sourcePort, targetPort, payload)
		pending = append(pending, packetQueueEntry{packet: packet, slot: slot, reusable: reusable, checksumValidated: true})
		if len(pending) == udpReplyBatchSize {
			if err := publish(); err != nil {
				return accepted, err
			}
		}
	}
	if err := publish(); err != nil {
		return accepted, err
	}
	return accepted, nil
}
