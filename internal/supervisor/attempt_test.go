// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"os"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestOpenerRemembers proves that the next connection begins with the version and the client identifier of the last
// one.
func TestOpenerRemembers(t *testing.T) {
	t.Parallel()

	t.Run("version", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			rig := newRig(t, "c", Config{})
			first := rig.reaching()

			rig.answer(connect(packet.V5, "c"), refused311)
			rig.answer(connect(packet.V311, "c"), accepted311)

			got := <-first
			require.NoError(t, got.err)
			assert.Equal(t, packet.V311, got.opened.Connect.Version)

			next := rig.reopening(0)
			rig.answer(connect(packet.V311, "c"), accepted311)
			require.NoError(t, (<-next).err)
		})
	})

	t.Run("client identifier", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			rig := newRig(t, "", Config{})
			first := rig.reaching()

			rig.answer(
				connect(packet.V5, ""),
				wire.Packet(0x20, []byte{0, 0}, wire.Properties(wire.Property(0x12, wire.Data("chosen")))),
			)

			got := <-first
			require.NoError(t, got.err)
			assert.Equal(t, "chosen", got.opened.ClientID)

			next := rig.reopening(0)
			rig.answer(connect(packet.V5, "chosen"), accepted)
			require.NoError(t, (<-next).err)
		})
	})
}

// TestOpenerVersions proves that the client tries the version of the last connection first.
func TestOpenerVersions(t *testing.T) {
	t.Parallel()

	both := []packet.Version{packet.V5, packet.V311}

	for _, test := range []struct {
		allowed, want []packet.Version
		last          packet.Version
	}{
		{both, both, 0},
		{both, both, packet.V5},
		{both, []packet.Version{packet.V311, packet.V5}, packet.V311},
		{[]packet.Version{packet.V311}, []packet.Version{packet.V311}, packet.V311},
	} {
		opener := &opener{config: Config{Versions: test.allowed}, version: test.last}
		assert.Equal(t, test.want, opener.versions(), "%+v", test)
	}

	assert.Equal(t, []packet.Version{packet.V5, packet.V311}, both, "the list of the client stays as it is")
}

// TestOpenerWaitsForTheAuthenticator proves that a connection does not begin an exchange while another one is under
// way.
func TestOpenerWaitsForTheAuthenticator(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rig := newRig(t, "", Config{Authenticator: stubAuthenticator{}})
		require.NoError(t, rig.exchanger.Begin(t.Context()))

		require.ErrorIs(t, (<-rig.reaching()).err, os.ErrDeadlineExceeded)
	})
}
