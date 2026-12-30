// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestKeepAliveNext proves what is due at a time, for a client that can be silent for 40 seconds and gives
// the broker 10 seconds to react.
func TestKeepAliveNext(t *testing.T) {
	t.Parallel()

	const second = time.Second

	tests := []struct {
		name          string
		before, after keepAlive
		now, arrival  time.Duration
		wait          time.Duration
		ping          bool
	}{
		{
			name: "nothing is due", now: 20 * second, arrival: 10 * second, wait: 15 * second,
			before: keepAlive{lastWrite: 5 * second}, after: keepAlive{lastWrite: 5 * second},
		},
		{
			name: "broker is silent", now: 30 * second, arrival: 0, wait: 10 * second, ping: true,
			before: keepAlive{lastWrite: 29 * second},
			after:  keepAlive{lastWrite: 29 * second, pinged: 30 * second, waits: true},
		},
		{
			name: "broker has reacted", now: 40 * second, arrival: 31 * second, wait: 20 * second,
			before: keepAlive{lastWrite: 30 * second, pinged: 30 * second}, after: keepAlive{lastWrite: 30 * second},
		},
		{
			name: "broker has not reacted yet", now: 35 * second, arrival: 0, wait: 5 * second,
			before: keepAlive{lastWrite: 30 * second, pinged: 30 * second},
			after:  keepAlive{lastWrite: 30 * second, pinged: 30 * second},
		},
		{
			name: "broker does not react", now: 40 * second, arrival: 0, wait: 0,
			before: keepAlive{lastWrite: 30 * second, pinged: 30 * second},
			after:  keepAlive{lastWrite: 30 * second, pinged: 30 * second},
		},
		{
			name: "write is under way", now: 40 * second, arrival: 0, wait: 15 * second,
			before: keepAlive{lastWrite: 30 * second, pinged: 30 * second, writeDue: 45 * second},
			after:  keepAlive{lastWrite: 30 * second, pinged: 30 * second, writeDue: 45 * second},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			for _, state := range []*keepAlive{&test.before, &test.after} {
				state.interval = 30 * second
				state.timeout = 10 * second
			}

			ping, wait := test.before.next(test.now, test.arrival)
			assert.Equal(t, test.ping, ping)
			assert.Equal(t, test.wait, wait)
			assert.Equal(t, test.after, test.before)
		})
	}
}

// TestKeepAliveBehindALargePacket proves that the broker has the whole time to react after a write that
// holds a large packet in front of the PINGREQ packet.
func TestKeepAliveBehindALargePacket(t *testing.T) {
	t.Parallel()

	const second = time.Second

	alive := newKeepAlive(0, 4*second, 10*second)

	alive.writing(1*second, slowestRate)

	ping, _ := alive.next(3*second, 0)
	require.True(t, ping)

	alive.wrote(4 * second)
	alive.writing(4*second, 20*slowestRate)
	alive.wrote(23 * second)

	_, wait := alive.next(24*second, 0)
	assert.Equal(t, 2*second, wait)

	_, wait = alive.next(32*second, 0)
	assert.Equal(t, 1*second, wait)
}
