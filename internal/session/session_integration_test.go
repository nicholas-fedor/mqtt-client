// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// world is a client and a broker that exchange messages over connections that break at any moment. It is also the store
// of the client.
type world struct {
	// t is the test.
	t *testing.T
	// random decides what happens next.
	random *rand.Rand
	// client is the session under test.
	client *session.Session
	// records holds what the client has stored.
	records map[string][]byte
	// broker is the other side.
	broker *broker
	// toBroker and toClient hold the packets that are on their way.
	toBroker, toClient []packet.Packet
	// working holds the messages that the application works on.
	working []*session.Delivery
	// delivered holds the numbers of the messages in the order in which the application got them.
	delivered []int
	// owed holds the numbers of the messages that the client has sent. They have to arrive.
	owed map[int]bool
	// settled holds the numbers of the messages at QoS 2 that the client has confirmed. The application
	// must not get them again.
	settled map[int]bool
	// published counts the messages of the client.
	published int
	// connected reports that there is a connection.
	connected bool
	// crashes reports that the client can lose its memory.
	crashes bool
	// version is the version of every connection.
	version packet.Version
}

const (
	// limit is how many unacknowledged messages each side accepts.
	limit = 4
	// total is how many messages each side sends.
	total = 60
)

// errCut is the end of a connection.
var errCut = errors.New("cut")

// TestExchange proves that messages arrive in both directions at the promised QoS and in order, whatever
// the moment at which the connection breaks or the client restarts [MQTT-4.3.2, MQTT-4.3.3, MQTT-4.6.0].
func TestExchange(t *testing.T) {
	t.Parallel()

	for _, crashes := range []bool{false, true} {
		for _, version := range []packet.Version{packet.V5, packet.V311} {
			t.Run(fmt.Sprintf("%s, crashes %t", version, crashes), func(t *testing.T) {
				t.Parallel()

				for seed := range uint64(300) {
					world := newWorld(t, seed, version, crashes)
					world.run()
					world.check()

					if t.Failed() {
						t.Fatalf("seed %d", seed)
					}
				}
			})
		}
	}
}

// newWorld returns a client and a broker without a connection.
func newWorld(t *testing.T, seed uint64, version packet.Version, crashes bool) *world {
	t.Helper()

	world := &world{
		t: t, random: rand.New(rand.NewPCG(seed, 1)), records: map[string][]byte{}, crashes: crashes, version: version,
		broker: &broker{t: t, received: map[uint16]bool{}}, owed: map[int]bool{}, settled: map[int]bool{},
	}
	world.start()

	return world
}

// number returns the number of a message, which is its payload.
func number(t *testing.T, publish *packet.Publish) int {
	t.Helper()

	number, err := strconv.Atoi(string(publish.Payload))
	require.NoError(t, err)

	return number
}

// numbered returns the message with a number. An odd one has QoS 1 and an even one QoS 2.
func numbered(number int) *packet.Publish {
	qos := packet.ExactlyOnce
	if number%2 == 1 {
		qos = packet.AtLeastOnce
	}

	return &packet.Publish{Topic: "topic", Payload: []byte(strconv.Itoa(number)), QoS: qos}
}

// start starts the client with what it has stored.
func (w *world) start() {
	w.client = session.New(session.Hooks{
		Refusal: func(packet.Type, packet.ReasonCode, string, *packet.Properties) error { return errCut },
		Report:  func(failure error) { assert.NoError(w.t, failure) },
	}, 1<<20, w)
	w.working = nil

	_, err := w.client.Load()
	require.NoError(w.t, err)
}

// run lets things happen at random, and then without trouble until nothing is left to do.
func (w *world) run() {
	for range 2000 {
		w.step(w.random.IntN(100))
	}

	for quiet := 0; quiet < 3; quiet++ {
		if w.settle() {
			quiet = 0
		}
	}
}

// step lets one thing happen.
func (w *world) step(kind int) {
	switch {
	case !w.connected:
		w.connect()
	case kind < 3:
		w.cut()
	case kind < 5 && w.crashes:
		w.cut()
		w.start()
	case kind < 20:
		w.publish()
	case kind < 40:
		w.write(w.crashes && w.random.IntN(20) == 0)
	case kind < 55:
		w.broker.send(w)
	case kind < 70:
		w.arriveAtBroker()
	case kind < 85:
		w.arriveAtClient()
	default:
		w.acknowledge()
	}
}

// settle lets everything happen that is left to do.
func (w *world) settle() bool {
	before := fmt.Sprint(w.published, w.broker.published, w.broker.arrived, w.delivered, w.broker.sending, w.records)

	if !w.connected {
		w.connect()
	}

	w.publish()
	w.write(false)
	w.broker.send(w)

	for len(w.toBroker) > 0 {
		w.arriveAtBroker()
	}

	for len(w.toClient) > 0 {
		w.arriveAtClient()
	}

	for len(w.working) > 0 {
		w.acknowledge()
	}

	after := fmt.Sprint(w.published, w.broker.published, w.broker.arrived, w.delivered, w.broker.sending, w.records)

	return before != after
}

// check compares what arrived with what was sent. A client that crashes can lose the messages that it has
// not stored, and get a message again that it has not stored as received.
func (w *world) check() {
	assert.Empty(w.t, w.broker.sending)
	assert.Equal(w.t, []string{"client"}, slices.Collect(maps.Keys(w.records)))

	w.checkOrder("client", w.delivered, !w.crashes)
	w.checkOrder("broker", w.broker.arrived, true)

	assert.Subset(w.t, w.broker.arrived, slices.Collect(maps.Keys(w.owed)))

	if !w.crashes {
		assert.Len(w.t, w.owed, total)
	}

	assert.Len(w.t, unique(w.delivered), total)
}

// checkOrder checks that the first copies are in order, and that a message at QoS 2 has only one copy.
func (w *world) checkOrder(name string, numbers []int, once bool) {
	first := unique(numbers)
	assert.True(w.t, slices.IsSorted(first), "%s: %v", name, first)

	if once {
		even := slices.DeleteFunc(slices.Clone(numbers), func(number int) bool { return number%2 == 1 })
		assert.Len(w.t, unique(even), len(even), name)
	}
}

// unique returns the numbers without their repetitions.
func unique(numbers []int) []int {
	seen := map[int]bool{}

	return slices.DeleteFunc(slices.Clone(numbers), func(number int) bool {
		defer func() { seen[number] = true }()

		return seen[number]
	})
}

// Apply stores changes of the client.
func (w *world) Apply(save map[string][]byte, remove []string) error {
	maps.Copy(w.records, save)

	for _, key := range remove {
		delete(w.records, key)
	}

	return nil
}

// Load returns what the client has stored.
func (w *world) Load() (map[string][]byte, error) {
	return maps.Clone(w.records), nil
}

// connect opens a connection.
func (w *world) connect() {
	w.connected = true
	w.broker.inFlight = map[uint16]bool{}
	w.broker.topic = ""

	terms := session.Terms{
		ClientID: "c", SendMaximum: limit, ReceiveMaximum: limit, MaximumQoS: packet.ExactlyOnce, Version: w.version,
		Lasting: true, Present: true,
	}
	if w.version == packet.V5 {
		terms.SendAliases = 1
		terms.ReceiveAliases = 1
	}

	w.client.Begin(terms)

	for _, message := range w.broker.sending {
		if message.released {
			w.toClient = append(w.toClient, &packet.PubRel{PacketID: message.publish.PacketID})

			continue
		}

		again := *message.publish
		again.Duplicate = true
		w.toClient = append(w.toClient, &again)
	}
}

// cut ends the connection. The packets that are on their way are lost.
func (w *world) cut() {
	w.connected = false
	w.toBroker = nil
	w.toClient = nil
	w.client.End(errCut)
}

// publish sends a message from the client.
func (w *world) publish() {
	if w.published < total {
		_, err := w.client.Publish(w.t.Context(), numbered(w.published))
		require.NoError(w.t, err)

		w.published++
	}
}

// write writes a batch of the client. A crash can come between storing and writing.
func (w *world) write(crash bool) {
	sent, err := w.client.Next(nil)
	require.NoError(w.t, err)

	reader := packet.NewReader(bytes.NewReader(sent), w.version, 0)

	next, err := reader.Read()
	for err == nil {
		w.toBroker = append(w.toBroker, next)

		w.promise(next)

		next, err = reader.Read()
	}

	require.ErrorIs(w.t, err, io.EOF)

	if crash {
		w.cut()
		w.start()

		return
	}

	w.client.Wrote()
}

// promise notes what a packet of the client commits it to. The client has stored that before it sends the
// packet, so it holds after a crash too.
func (w *world) promise(sent packet.Packet) {
	switch sent := sent.(type) {
	case *packet.Publish:
		w.owed[number(w.t, sent)] = true
	case *packet.PubRec:
		for _, message := range w.broker.sending {
			if message.publish.PacketID == sent.PacketID {
				w.settled[number(w.t, message.publish)] = true
			}
		}
	default:
	}
}

// arriveAtBroker lets the next packet reach the broker.
func (w *world) arriveAtBroker() {
	if len(w.toBroker) == 0 {
		return
	}

	next := w.toBroker[0]
	w.toBroker = w.toBroker[1:]

	if answer := w.broker.handle(next); answer != nil {
		w.toClient = append(w.toClient, answer)
	}
}

// arriveAtClient lets the next packet reach the client.
func (w *world) arriveAtClient() {
	if len(w.toClient) == 0 {
		return
	}

	next := w.toClient[0]
	w.toClient = w.toClient[1:]

	publish, ok := next.(*packet.Publish)
	if !ok {
		require.NoError(w.t, w.client.Handle(next))

		return
	}

	copied := *publish

	delivery, err := w.client.Receive(&copied)
	require.NoError(w.t, err)

	if delivery != nil {
		assert.False(w.t, w.settled[number(w.t, publish)], "the application gets it again")
		w.working = append(w.working, delivery)
		w.delivered = append(w.delivered, number(w.t, publish))
	}
}

// acknowledge lets the application finish one of its messages.
func (w *world) acknowledge() {
	if len(w.working) == 0 {
		return
	}

	index := w.random.IntN(len(w.working))
	require.NoError(w.t, w.client.Acknowledge(w.working[index], packet.Success, ""))
	w.working = slices.Delete(w.working, index, index+1)
}
