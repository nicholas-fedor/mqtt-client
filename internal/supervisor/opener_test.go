// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestOpenerDiscard proves that the client asks for a CONNECT packet that discards the session, and that it leaves
// then. The next connection asks for a session that lasts again.
func TestOpenerDiscard(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rig := newRig(t, "c", Config{})
		discarded := start(func() error { return rig.discard(t.Context()) })

		rig.visit()
		require.NoError(t, <-discarded)

		next := rig.reaching()
		rig.answer(connect(packet.V5, "c"), accepted)
		require.NoError(t, (<-next).err)
	})
}

// TestOpenerDiscardNothing proves that the client does not connect when the broker cannot have a session.
func TestOpenerDiscardNothing(t *testing.T) {
	t.Parallel()

	require.NoError(t, newOpener(Config{Lasting: true}, "").discard(t.Context()))
	require.NoError(t, newOpener(Config{}, "c").discard(t.Context()))
}

// TestOpenerReachAfterALossElsewhere proves that the client gives up at once when an attempt fails because another client
// has lost its connection for good.
func TestOpenerReachAfterALossElsewhere(t *testing.T) {
	t.Parallel()

	refused := lost(packet.TypeDisconnect, packet.NotAuthorized)

	for name, change := range map[string]func(config *Config){
		"credentials": func(config *Config) {
			config.Prepare = func(context.Context) (func(request Request) *packet.Connect, error) {
				return nil, fmt.Errorf("credentials: %w", refused)
			}
		},
		"dial": func(config *Config) {
			config.Dial = func(context.Context, string, string) (net.Conn, error) { return nil, refused }
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newRig(t, "c", Config{})
				change(&rig.config)

				ctx, stop := context.WithTimeout(t.Context(), time.Minute)
				defer stop()

				_, err := rig.reach(ctx)
				require.ErrorIs(t, err, link.ErrConnectionLost)
				assert.Empty(t, rig.asked)
				assert.False(t, IsTemporary(err, inspect))
			})
		})
	}
}

// TestOpenerReopen proves that the client tries again after every error, reports each one, and counts the failures
// until a connection has lasted a minute.
func TestOpenerReopen(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		lasted time.Duration
		want   []int
	}{
		"short connection": {time.Minute - time.Nanosecond, []int{4, 5}},
		"long connection":  {time.Minute, []int{1, 2}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newRig(t, "c", Config{})

				rig.failures = 3

				next := rig.reopening(test.lasted)

				rig.answer(connect(packet.V5, "c"), []byte{0x20, 3, 0, 0x87, 0})
				rig.answer(connect(packet.V5, "c"), accepted)
				require.NoError(t, (<-next).err)
				assert.Equal(t, test.want, rig.asked)
				require.Len(t, rig.reports, 1)
				assert.Equal(t, &refusal{kind: packet.TypeConnAck, code: packet.NotAuthorized}, rig.reports[0])
			})
		})
	}
}

// TestOpenerReopenStops proves that the reason comes back when there is no other attempt. After a takeover the retry
// policy has no say.
func TestOpenerReopenStops(t *testing.T) {
	t.Parallel()

	takeover := &refusal{kind: packet.TypeDisconnect, code: packet.SessionTakenOver}
	stops := func(int, error) (time.Duration, bool) { return 0, false }

	for name, test := range map[string]struct {
		reason error
		config Config
	}{
		"policy":   {errStub, Config{Retry: stops}},
		"takeover": {takeover, Config{}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				opened, err := newRig(t, "", test.config).reopen(t.Context(), test.reason, 0)
				assert.Nil(t, opened)
				assert.Equal(t, test.reason, err)
			})
		})
	}
}

// TestOpenerReopenEnds proves that the end of the client ends the wait and the attempt, and that neither is reported.
func TestOpenerReopenEnds(t *testing.T) {
	t.Parallel()

	// The client waits a second and then dials a broker that does not accept.
	for name, after := range map[string]time.Duration{
		"before": 0, "during the wait": time.Second / 2, "during the attempt": 2 * time.Second,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newRig(t, "", Config{})
				ctx, cancel := context.WithTimeoutCause(t.Context(), after, errStub)

				defer cancel()

				opened, err := rig.reopen(ctx, os.ErrClosed, 0)
				assert.Nil(t, opened)
				require.ErrorIs(t, err, errStub)
				assert.Empty(t, rig.reports)
			})
		})
	}
}
