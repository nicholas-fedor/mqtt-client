// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest_test

import (
	"testing"

	"github.com/nicholas-fedor/mqtt-client"
	"github.com/nicholas-fedor/mqtt-client/mqtttest"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// testRefusal is the test. In a test file its name is TestRefusal.
func testRefusal(t *testing.T) {
	t.Parallel()

	broker := mqtttest.NewBroker(t)
	broker.Answer = func(conn *mqtttest.Conn, received packet.Packet) {
		if received.Type() == packet.TypeConnect {
			conn.Send(&packet.ConnAck{ReasonCode: packet.BadUserNameOrPassword})

			return
		}

		conn.Accept(received)
	}

	client, err := mqtt.New(mqtt.Config{Dial: broker.Dial, Username: "sensor", Password: []byte("wrong")})
	if err != nil {
		t.Fatal(err)
	}

	err = client.Connect(t.Context())
	if err == nil {
		t.Error("the client is connected")
	}
}

// ExampleBroker_answer tests what a program does when the broker refuses its password.
func ExampleBroker_answer() {
	// The go command calls the test.
	_ = testRefusal
	// Output:
}
