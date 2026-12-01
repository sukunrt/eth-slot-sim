// Package rng is the generator of every seeded draw.
package rng

import (
	"crypto/sha256"
	"encoding/binary"
	"math/rand/v2"
)

// New is the generator for one draw stream, keyed by integers only: ChaCha8 seeded with the
// SHA-256 of the key, so every (seed, stream...) key gets its own stream.
func New(seed int64, stream ...int) *rand.Rand {
	key := binary.LittleEndian.AppendUint64(nil, uint64(seed))
	for _, s := range stream {
		key = binary.LittleEndian.AppendUint64(key, uint64(s))
	}
	return rand.New(rand.NewChaCha8(sha256.Sum256(key)))
}
