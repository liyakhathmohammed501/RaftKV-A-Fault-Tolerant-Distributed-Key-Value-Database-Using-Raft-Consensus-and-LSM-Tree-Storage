package storage

import (
	"hash/fnv"
)

type BloomFilter struct {
	bits      []uint64
	bitCount  uint64
	hashCount uint64
}

func NewBloomFilter(expectedItems int) *BloomFilter {
	bitCount := uint64(64)
	if expectedItems > 0 {
		const maxBits = uint64(1 << 30)
		if uint64(expectedItems) > maxBits/10 {
			bitCount = maxBits
		} else {
			bitCount = uint64(expectedItems) * 10
		}
	}

	return &BloomFilter{
		bits:      make([]uint64, (bitCount+63)/64),
		bitCount:  bitCount,
		hashCount: 7,
	}
}

func (b *BloomFilter) Add(value string) {
	first, second := bloomHashes(value)
	for i := uint64(0); i < b.hashCount; i++ {
		b.setBit((first + i*second) % b.bitCount)
	}
}

func (b *BloomFilter) MayContain(value string) bool {
	first, second := bloomHashes(value)
	for i := uint64(0); i < b.hashCount; i++ {
		if !b.hasBit((first + i*second) % b.bitCount) {
			return false
		}
	}
	return true
}

func (b *BloomFilter) setBit(index uint64) {
	b.bits[index/64] |= uint64(1) << (index % 64)
}

func (b *BloomFilter) hasBit(index uint64) bool {
	return b.bits[index/64]&(uint64(1)<<(index%64)) != 0
}

func bloomHashes(value string) (uint64, uint64) {
	firstHash := fnv.New64a()
	_, _ = firstHash.Write([]byte(value))
	secondHash := fnv.New64()
	_, _ = secondHash.Write([]byte(value))
	second := secondHash.Sum64() | 1
	return firstHash.Sum64(), second
}
