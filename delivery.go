// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"cmp"
	"context"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Handler gets the messages of the broker.
type Handler interface {
	// Receive handles a message. The client calls it for one message at a time, in the order in which they
	// arrived. The context ends when the client has stopped, as [Client.Done] tells.
	Receive(ctx context.Context, delivery *Delivery)
}

// HandlerFunc is a function that is a [Handler].
type HandlerFunc func(ctx context.Context, delivery *Delivery)

// Delivery is a message from the broker.
//
// The application can keep it and change it. One that it makes itself, such as in a test, has nothing to
// acknowledge.
type Delivery struct { // betteralign:ignore // The embedded message comes first.
	Message

	// consumer is the one that the message comes from, or nil.
	consumer *consumer
	// received is the exchange of the message. It is nil when there is nothing to acknowledge.
	received *session.Delivery
	// SubscriptionIdentifiers holds the [Subscription.Identifier] of each subscription that the message
	// matches, as far as they have one. Only 5.0 has them.
	SubscriptionIdentifiers []uint32
	// size is the memory that the message takes in the queue.
	size int
	// takers is how many functions the message goes to. A [Router] counts until it passes the message on.
	takers int32
	// Duplicate reports that the broker may have sent the message before.
	Duplicate bool
}

// newDelivery returns the message of a PUBLISH packet.
//
// Parameters:
//   - consumer: the one that got the message.
//   - publish: the packet.
//   - received: the exchange of the message.
//
// Returns:
//   - *Delivery: the message. It shares memory with the packet.
func newDelivery(consumer *consumer, publish *packet.Publish, received *session.Delivery) *Delivery {
	properties := cmp.Or(publish.Properties, new(packet.Properties))

	if publish.QoS == AtMostOnce {
		received = nil
	}

	return &Delivery{
		Topic: publish.Topic, ContentType: properties.ContentType, ResponseTopic: properties.ResponseTopic,
		Payload: publish.Payload, CorrelationData: properties.CorrelationData,
		UserProperties: properties.UserProperties, Expiry: expiry(properties.MessageExpiryInterval),
		QoS: publish.QoS, Retain: publish.Retain, UTF8: properties.PayloadFormat == packet.FormatUTF8,
		consumer: consumer, received: received, SubscriptionIdentifiers: properties.SubscriptionIdentifiers,
		size: session.Size(publish), takers: 1, Duplicate: publish.Duplicate,
	}
}

// Receive calls the function.
//
// Parameters:
//   - ctx: ends when the client has stopped.
//   - delivery: the message.
func (f HandlerFunc) Receive(ctx context.Context, delivery *Delivery) {
	f(ctx, delivery)
}

// Ack tells the broker that the application is done with the message. The client does this itself when the
// handler returns, unless [Config.ManualAck] is set. Only the first call for a message has an effect.
//
// The broker gets the acknowledgements in the order in which the messages arrived. One therefore waits for
// those of earlier messages.
func (d *Delivery) Ack() {
	_ = d.Reject(packet.Success, "") //nolint:errcheck // Every version can carry a success.
}

// Reject tells the broker that the application does not accept the message. The broker does not send it
// again. A message at QoS 0 has no answer, so nothing happens.
//
// Parameters:
//   - code: the reason code, such as [packet.NotAuthorized].
//   - reason: the explanation for the broker, or empty. The client leaves it out when the broker does not
//     accept a packet of that size.
//
// Returns:
//   - error: the reason why the broker cannot be told, or nil. The message is then not acknowledged. 3.1.1
//     has no rejections, so it is an [ErrUnsupported] there.
func (d *Delivery) Reject(code ReasonCode, reason string) error {
	if d.received == nil {
		return nil
	}

	return d.consumer.session.Acknowledge(d.received, code, reason) //nolint:wrapcheck // The error names the packet.
}

// expiry returns the [Message.Expiry] of a received message.
//
// Parameters:
//   - interval: the property in seconds, or nil when the message does not expire.
//
// Returns:
//   - [time.Duration]: the time that is left. For a message that is about to expire it is not 0, because that
//     stands for one that does not.
func expiry(interval *uint32) time.Duration {
	if interval == nil {
		return 0
	}

	return max(1, time.Duration(*interval)*time.Second)
}
