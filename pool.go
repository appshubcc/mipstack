package mipstack

import "sync"

// Size-classed backing pools shared by packet output, TCP receive payloads,
// and TCP send chunks. Each class stores pointers to fixed arrays, so Put does
// not allocate, and only slices whose capacity equals a class are returned.
var (
	pooledBuffers2K  = sync.Pool{New: func() any { return new([2048]byte) }}
	pooledBuffers4K  = sync.Pool{New: func() any { return new([4096]byte) }}
	pooledBuffers8K  = sync.Pool{New: func() any { return new([8192]byte) }}
	pooledBuffers9K  = sync.Pool{New: func() any { return new([9000]byte) }}
	pooledBuffers16K = sync.Pool{New: func() any { return new([16384]byte) }}
	pooledBuffers32K = sync.Pool{New: func() any { return new([32768]byte) }}
	pooledBuffers64K = sync.Pool{New: func() any { return new([65536]byte) }}
)

// pooledBufferClass returns the smallest class holding size, or zero when
// size exceeds every class.
func pooledBufferClass(size int) int {
	switch {
	case size <= 2048:
		return 2048
	case size <= 4096:
		return 4096
	case size <= 8192:
		return 8192
	case size <= 9000:
		return 9000
	case size <= 16384:
		return 16384
	case size <= 32768:
		return 32768
	case size <= 65536:
		return 65536
	default:
		return 0
	}
}

// isPooledCap reports whether capacity matches a pool class exactly.
func isPooledCap(capacity int) bool {
	return pooledBufferClass(capacity) == capacity
}

// getPooledBuffer returns a slice of length size whose bytes are not zeroed.
func getPooledBuffer(size int) []byte {
	return getPooledBufferCapped(size, 65536)
}

// getPooledBufferCapped returns pooled storage only when its class capacity
// does not exceed maximum, and an exact allocation otherwise.
func getPooledBufferCapped(size, maximum int) []byte {
	class := pooledBufferClass(size)
	if class == 0 || class > maximum {
		return make([]byte, size)
	}
	switch class {
	case 2048:
		return pooledBuffers2K.Get().(*[2048]byte)[:size]
	case 4096:
		return pooledBuffers4K.Get().(*[4096]byte)[:size]
	case 8192:
		return pooledBuffers8K.Get().(*[8192]byte)[:size]
	case 9000:
		return pooledBuffers9K.Get().(*[9000]byte)[:size]
	case 16384:
		return pooledBuffers16K.Get().(*[16384]byte)[:size]
	case 32768:
		return pooledBuffers32K.Get().(*[32768]byte)[:size]
	default:
		return pooledBuffers64K.Get().(*[65536]byte)[:size]
	}
}

// putPooledBuffer recycles exclusively owned storage whose capacity matches a
// class. The caller must not retain any slice of buffer afterwards.
func putPooledBuffer(buffer []byte) {
	switch cap(buffer) {
	case 2048:
		pooledBuffers2K.Put((*[2048]byte)(buffer[:2048]))
	case 4096:
		pooledBuffers4K.Put((*[4096]byte)(buffer[:4096]))
	case 8192:
		pooledBuffers8K.Put((*[8192]byte)(buffer[:8192]))
	case 9000:
		pooledBuffers9K.Put((*[9000]byte)(buffer[:9000]))
	case 16384:
		pooledBuffers16K.Put((*[16384]byte)(buffer[:16384]))
	case 32768:
		pooledBuffers32K.Put((*[32768]byte)(buffer[:32768]))
	case 65536:
		pooledBuffers64K.Put((*[65536]byte)(buffer[:65536]))
	}
}
