// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// stubAuthenticator is an authenticator without any data.
type stubAuthenticator struct{}

// rig is an opener with the network that it connects to, and what it asks and reports.
type rig struct {
	*Opener

	t       *testing.T
	network *wire.Network
	// asked holds the numbers of failures that the retry policy got.
	asked []int
	// reports holds the reported errors.
	reports []error
}

// refusal is a refusal by the broker.
type refusal struct {
	kind packet.Type
	code packet.ReasonCode
}

// result is the result of a call that opens a connection.
type result struct {
	opened *Admission
	err    error
}

// errStub is the error of a function that the test supplies.
var errStub = errors.New("stub")

// The packets of the tests.
var (
	normalEnd   = []byte{0xE0, 0}
	accepted    = wire.Packet(0x20, []byte{0, 0}, wire.Properties())
	accepted311 = []byte{0x20, 2, 0, 0}
	refused311  = []byte{0x20, 2, 0, 1}
)

// Continue answers a challenge.
func (stubAuthenticator) Continue(context.Context, []byte) ([]byte, error) { return nil, nil }

// Finish takes the data of the success.
func (stubAuthenticator) Finish(context.Context, []byte) error { return nil }

// Method returns the name of the method.
func (stubAuthenticator) Method() string { return "STUB" }

// Start returns the first data.
func (stubAuthenticator) Start(context.Context) ([]byte, error) { return nil, nil }

// Error describes the refusal.
func (r *refusal) Error() string { return fmt.Sprintf("refused: %s %s", r.kind, r.code) }

// newRig returns a rig. Its session outlives a connection. It waits a second before each attempt, and it takes ten for
// one at most.
func newRig(t *testing.T, clientID string, config Config) *rig {
	t.Helper()

	rig := &rig{t: t, network: wire.NewNetwork(t)}

	config.Session = session.New(session.Hooks{Report: rig.report}, 1<<20, nil)
	config.Dial = rig.network.Dial
	config.Refusal = func(kind packet.Type, code packet.ReasonCode, _ string, _ *packet.Properties) error {
		return &refusal{kind: kind, code: code}
	}
	config.Inspect = inspect
	config.Report = rig.report
	config.Timeout = 10 * time.Second
	config.Lasting = true
	config.Versions = []packet.Version{packet.V5, packet.V311}
	config.Prepare = func(context.Context) (func(request Request) *packet.Connect, error) { return introduce, nil }

	if config.Retry == nil {
		config.Retry = func(failures int, _ error) (time.Duration, bool) {
			rig.asked = append(rig.asked, failures)

			return time.Second, true
		}
	}

	rig.Opener = NewOpener(config, clientID)

	return rig
}

// reach opens the first connection in a goroutine.
func (r *rig) reach() <-chan result {
	return start(func() (*Admission, error) { return r.Reach(r.t.Context()) })
}

// reopen opens the next connection in a goroutine, after one that lasted some time.
func (r *rig) reopen(lasted time.Duration) <-chan result {
	return start(func() (*Admission, error) { return r.Reopen(r.t.Context(), errStub, lasted) })
}

// report notes an error.
func (r *rig) report(failure error) {
	r.reports = append(r.reports, failure)
}

// answer accepts a network connection, checks the CONNECT packet and answers it.
func (r *rig) answer(want, answer []byte) *wire.Broker {
	r.t.Helper()

	broker := r.network.Accept()
	broker.Expect(want)
	broker.Send(answer)

	return broker
}

// inspect returns the packet and the code of a refusal.
func inspect(failure error) (packet.Type, packet.ReasonCode, bool) {
	refused, ok := errors.AsType[*refusal](failure)
	if !ok {
		return 0, 0, false
	}

	return refused.kind, refused.code, true
}

// introduce returns a CONNECT packet.
func introduce(request Request) *packet.Connect {
	return &packet.Connect{
		Properties: new(packet.Properties), ClientID: request.ClientID, Version: request.Version,
		CleanStart: request.Discard,
	}
}

// connect returns the bytes of the CONNECT packet for a session that lasts.
func connect(version packet.Version, clientID string) []byte {
	return connectWith(version, 0, clientID)
}

// connectWith returns the bytes of a CONNECT packet with flags.
func connectWith(version packet.Version, flags byte, clientID string) []byte {
	var properties []byte
	if version == packet.V5 {
		properties = wire.Properties()
	}

	return wire.Packet(
		0x10, wire.Data("MQTT"), []byte{byte(version), flags}, wire.U16(0), properties, wire.Data(clientID),
	)
}

// start makes a call in a goroutine and returns its result later.
func start(call func() (*Admission, error)) <-chan result {
	results := make(chan result, 1)

	go func() {
		opened, err := call()
		results <- result{opened: opened, err: err}
	}()

	return results
}
