// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import "math"

// identifiers hands out packet identifiers. The messages and the requests of the client share them.
type identifiers struct {
	// used has a bit for each packet identifier whose exchange is not over.
	used [(math.MaxUint16 + 1) / wordBits]uint64
	// count is the number of packet identifiers in use.
	count int
	// last is the packet identifier that was handed out last.
	last uint16
}

// wordBits is the number of packet identifiers in a word of the set.
const wordBits = 64

// free reports whether there is an unused packet identifier.
//
// Returns:
//   - bool: true when there is one.
func (i *identifiers) free() bool {
	return i.count < math.MaxUint16
}

// release ends the use of a packet identifier.
//
// Parameters:
//   - id: the packet identifier, which is in use.
func (i *identifiers) release(id uint16) {
	i.used[id/wordBits] &^= 1 << (id % wordBits)
	i.count--
}

// reserve marks a packet identifier as used.
//
// Parameters:
//   - id: the packet identifier, which is not in use.
func (i *identifiers) reserve(id uint16) {
	i.used[id/wordBits] |= 1 << (id % wordBits)
	i.count++
}

// take returns an unused packet identifier and marks it as used. The caller has made sure that there is
// one.
//
// Returns:
//   - uint16: the packet identifier, which is not 0.
func (i *identifiers) take() uint16 {
	for {
		i.last++

		word := i.used[i.last/wordBits]
		if word == math.MaxUint64 {
			// All the packet identifiers of the word are in use.
			i.last |= wordBits - 1

			continue
		}

		if i.last != 0 && word&(1<<(i.last%wordBits)) == 0 {
			i.reserve(i.last)

			return i.last
		}
	}
}
