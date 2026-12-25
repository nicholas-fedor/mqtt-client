// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest_test

import (
	"context"
	"testing"

	"github.com/nicholas-fedor/mqtt-client"
	"github.com/nicholas-fedor/mqtt-client/mqtttest"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// report is the code under test. It publishes that the door is open.
func report(ctx context.Context, client *mqtt.Client) error {
	_, err := client.Publish(ctx, mqtt.Message{
		Topic: "home/door", Payload: []byte("open"), QoS: mqtt.AtLeastOnce,
	})

	return err
}

// testReport is the test. In a test file its name is TestReport.
func testReport(t *testing.T) {
	t.Parallel()

	broker := mqtttest.NewBroker(t)

	client, err := mqtt.New(mqtt.Config{Dial: broker.Dial})
	if err != nil {
		t.Fatal(err)
	}

	err = client.Connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	err = report(t.Context(), client)
	if err != nil {
		t.Error(err)
	}

	messages := broker.Conns()[0].Received[*packet.Publish]()
	if len(messages) != 1 || string(messages[0].Payload) != "open" {
		t.Errorf("the broker got %v", messages)
	}

	err = client.Disconnect(t.Context())
	if err != nil {
		t.Error(err)
	}
}

// ExampleNewBroker tests a function that publishes a message.
func ExampleNewBroker() {
	// The go command calls the test.
	_ = testReport
	// Output:
}
