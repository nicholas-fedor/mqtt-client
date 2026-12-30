// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestExchangerQuotesTheBroker proves that an error of the authenticator stays on one line. It can hold what the
// broker sent as a challenge or with the success.
func TestExchangerQuotesTheBroker(t *testing.T) {
	t.Parallel()

	authenticator := &stubAuthenticator{err: map[string]error{
		"continue": errors.New("server error: a\nb"), "finish": errors.New("server error: c\x1b"),
	}}
	exchanger := NewExchanger(authenticator)
	challenge := exchanger.packet(packet.ContinueAuthentication, nil)

	_, err := exchanger.answer(t.Context(), challenge)
	require.EqualError(t, err, `authentication: server error: a\nb`)
	require.EqualError(t, exchanger.finish(t.Context(), nil), `authentication: server error: c\x1b`)
}
