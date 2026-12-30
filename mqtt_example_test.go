// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/nicholas-fedor/mqtt-client"
	"github.com/nicholas-fedor/mqtt-client/filestore"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Example receives messages and publishes one.
func Example() { //nolint:testableexamples // It needs a broker.
	ctx := context.Background()

	router := new(mqtt.Router)

	err := router.Handle("home/+/door", func(_ context.Context, delivery *mqtt.Delivery) {
		log.Printf("%q is %q", delivery.Topic, delivery.Payload)
	})
	if err != nil {
		log.Fatal(err)
	}

	client, err := mqtt.New(mqtt.Config{
		Address:  "broker.example.com:8883",
		TLS:      &tls.Config{MinVersion: tls.VersionTLS12},
		Username: "sensor",
		Password: []byte("secret"),
		Handler:  router,
	})
	if err != nil {
		log.Fatal(err)
	}

	err = client.Connect(ctx)
	if err != nil {
		log.Fatal(err)
	}

	_, err = client.Subscribe(ctx, mqtt.Subscription{Filter: "home/+/door", QoS: mqtt.AtLeastOnce})
	if err != nil {
		log.Print(err)
	}

	_, err = client.Publish(ctx, mqtt.Message{
		Topic: "home/front/door", Payload: []byte("open"), QoS: mqtt.AtLeastOnce,
	})
	if err != nil {
		log.Print(err)
	}

	err = client.Disconnect(ctx)
	if err != nil {
		log.Print(err)
	}
}

// ExampleClient_PublishAsync publishes many messages without waiting for each one.
func ExampleClient_PublishAsync() { //nolint:testableexamples // It needs a broker.
	ctx := context.Background()

	client, err := mqtt.New(mqtt.Config{Address: "broker.example.com"})
	if err != nil {
		log.Fatal(err)
	}

	err = client.Connect(ctx)
	if err != nil {
		log.Fatal(err)
	}

	publications := make([]*mqtt.Publication, 0, 100)

	for number := range cap(publications) {
		publication, err := client.PublishAsync(ctx, mqtt.Message{
			Topic: "numbers", Payload: []byte(strconv.Itoa(number)), QoS: mqtt.AtLeastOnce,
		})
		if err != nil {
			log.Fatal(err)
		}

		publications = append(publications, publication)
	}

	for number, publication := range publications {
		_, err := publication.Wait(ctx)
		if err != nil {
			log.Printf("message %d: %v", number, err)
		}
	}
}

// ExampleConfig_credentials gets a new token for each connection.
func ExampleConfig_credentials() {
	newToken := func(context.Context) (string, error) { return "token", nil }

	_, err := mqtt.New(mqtt.Config{
		Address: "broker.example.com:8883",
		TLS:     new(tls.Config),
		Credentials: func(ctx context.Context) (mqtt.Credentials, error) {
			token, err := newToken(ctx)
			if err != nil {
				return mqtt.Credentials{}, err
			}

			return mqtt.Credentials{Username: "sensor", Password: []byte(token)}, nil
		},
	})
	fmt.Println(err)
	// Output: <nil>
}

// ExampleConfig_session keeps the session for a day. The messages that arrive while the program does not run are
// delivered when it starts again.
func ExampleConfig_session() { //nolint:testableexamples // It needs a broker.
	store, err := filestore.Open("/var/lib/sensor/mqtt")
	if err != nil {
		log.Fatal(err)
	}

	client, err := mqtt.New(mqtt.Config{
		Address:       "broker.example.com",
		ClientID:      "sensor-7",
		SessionExpiry: 24 * time.Hour,
		Store:         store,
		Handler: mqtt.HandlerFunc(func(_ context.Context, delivery *mqtt.Delivery) {
			log.Printf("%q: %q", delivery.Topic, delivery.Payload)
		}),
	})
	if err != nil {
		log.Fatal(err)
	}

	err = client.Connect(context.Background())
	if err != nil {
		log.Fatal(err)
	}

	<-client.Done()
	log.Print(client.Err(), store.Close())
}

// ExampleDelivery_Ack acknowledges each message when a worker is done with it.
func ExampleDelivery_Ack() { //nolint:testableexamples // It needs a broker.
	jobs := make(chan *mqtt.Delivery)

	client, err := mqtt.New(mqtt.Config{
		Address:   "broker.example.com",
		ManualAck: true,
		Handler: mqtt.HandlerFunc(func(ctx context.Context, delivery *mqtt.Delivery) {
			select {
			case jobs <- delivery:
			case <-ctx.Done():
			}
		}),
	})
	if err != nil {
		log.Fatal(err)
	}

	for range 4 {
		go func() {
			for delivery := range jobs {
				log.Printf("working on %q", delivery.Payload)
				delivery.Ack()
			}
		}()
	}

	err = client.Connect(context.Background())
	if err != nil {
		log.Fatal(err)
	}
}

// ExampleIsTemporary stops the client when the broker refuses it after a lost connection. The wait grows by a second
// with each failure, up to a minute.
func ExampleIsTemporary() {
	config := mqtt.Config{
		Address: "broker.example.com:1883",
		Retry: func(failures int, err error) (time.Duration, bool) {
			return time.Duration(min(failures, 60)) * time.Second, mqtt.IsTemporary(err)
		},
	}

	// The client calls Retry with such errors.
	fmt.Println(config.Retry(1, mqtt.ErrConnectionLost))
	fmt.Println(config.Retry(2, &mqtt.ReasonError{Packet: packet.TypeConnAck, Code: packet.ServerBusy}))
	fmt.Println(config.Retry(3, &mqtt.ReasonError{Packet: packet.TypeConnAck, Code: packet.NotAuthorized}))
	// Output:
	// 1s true
	// 2s true
	// 3s false
}

// ExampleReasonError tells a refusal by the broker from other errors.
func ExampleReasonError() {
	// Client.Publish returns such an error.
	err := fmt.Errorf("publishing: %w", &mqtt.ReasonError{
		Packet: packet.TypePubAck, Subject: "home/door", Code: packet.NotAuthorized, Reason: "read only",
	})

	if refusal, ok := errors.AsType[*mqtt.ReasonError](err); ok {
		fmt.Printf("%s: %s: %q\n", refusal.Subject, refusal.Code, refusal.Reason)
	}
	// Output: home/door: Not authorized (0x87): "read only"
}

// ExampleRouter passes messages to functions by their topics. The client calls Receive when the router is the handler
// of its configuration.
func ExampleRouter() {
	router := new(mqtt.Router)

	err := errors.Join(
		router.Handle("home/+/door", func(_ context.Context, delivery *mqtt.Delivery) {
			fmt.Printf("door: %s\n", delivery.Payload)
		}),
		router.Handle("home/#", func(_ context.Context, delivery *mqtt.Delivery) {
			fmt.Printf("%s: %s\n", delivery.Topic, delivery.Payload)
		}),
	)
	if err != nil {
		fmt.Println(err)
	}

	router.Receive(context.Background(), &mqtt.Delivery{
		Topic: "home/front/door", Payload: []byte("open"),
	})
	// Output:
	// door: open
	// home/front/door: open
}
