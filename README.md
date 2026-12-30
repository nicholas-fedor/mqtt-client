<!-- markdownlint-disable MD033 MD041 -->
<div align="center">

<img src=".github/assets/logo.svg" alt="mqtt-client logo" width="160">

# mqtt-client

[![Go Reference](https://pkg.go.dev/badge/github.com/nicholas-fedor/mqtt-client.svg)](https://pkg.go.dev/github.com/nicholas-fedor/mqtt-client)
[![Coverage](https://codecov.io/gh/nicholas-fedor/mqtt-client/graph/badge.svg)](https://codecov.io/gh/nicholas-fedor/mqtt-client)
[![License](https://img.shields.io/github/license/nicholas-fedor/mqtt-client)](LICENSE)

An MQTT 5.0 and 3.1.1 client library for Go.

</div>

## Features

- MQTT 5.0 and 3.1.1, chosen by what the broker accepts
- Every packet, property and QoS level, checked against both specifications ([Conformance](docs/conformance.md))
- Automatic reconnecting that resumes the session and finishes what was under way
- Errors that carry the broker's reason code and reason string
- Session state in memory or on disk
- Automatic or manual acknowledgement, always in the order the specification asks for
- Wills, shared subscriptions, topic aliases, enhanced authentication and flow control
- TCP, TLS, WebSocket, or any `net.Conn` you supply
- No dependencies beyond the standard library

## Usage

### Prerequisites

- Requires Go 1.27+.

### Installation

To add the module:

```sh
go get github.com/nicholas-fedor/mqtt-client
```

Add the following import:

```go
import "github.com/nicholas-fedor/mqtt-client"
```

> [!NOTE]
> The import path ends in `mqtt-client`, but the package is named `mqtt`.

### Connecting

`mqtt.New` checks the configuration, and `Connect` makes the first connection. From then on the client reconnects on its own until you disconnect it. It stops by itself only when another client takes over its session or when `Retry` gives up. `Done` and `Err` tell you when and why.

```go
client, err := mqtt.New(mqtt.Config{
    Address:  "broker.example.com:8883",
    TLS:      &tls.Config{},
    Username: "sensor",
    Password: []byte("secret"),
})
if err != nil {
    return err
}

err = client.Connect(ctx)
if err != nil {
    return err
}
defer client.Disconnect(context.Background())
```

- Without a port, the address uses 1883, or 8883 with TLS.
- `Connect` returns at once when the broker refuses the client, for example for a wrong password. It keeps trying after a network error until the context ends.
- The wait between two attempts grows from a second to a minute. `Retry` takes a function that decides otherwise. `mqtt.IsTemporary` tells it whether a failure can go away on its own. With `mqtt.NoRetry` the client tries only once, and a lost connection stops it.
- `Credentials` takes a function in place of a fixed name and password. The client calls it for every connection, so it can supply a fresh token.

### Publishing

`Publish` returns once the broker has the message. At QoS 0 it returns once the message is written to the connection.

```go
_, err := client.Publish(ctx, mqtt.Message{
    Topic:   "home/door",
    Payload: []byte("open"),
    QoS:     mqtt.AtLeastOnce,
    Retain:  true,
})
```

`PublishAsync` returns as soon as the client has taken the message, and reports its outcome later. Messages go out in the order of the calls.

```go
publication, err := client.PublishAsync(ctx, message)
if err != nil {
    return err
}

result, err := publication.Wait(ctx)
```

Up to 64 MiB of messages can wait to be sent. A further call waits for room. `MaximumQueueSize` sets another limit.

`SendMaximum` limits how many messages at QoS 1 and 2 are under way at once. A 5.0 broker sets such a limit itself. A 3.1.1 broker cannot tell its limit, so the default is 20 there. A higher number is faster on a slow network, if the broker allows it.

A call made without a connection waits for one. When its context ends first, the message is withdrawn, unless it was already sent.

A message that was sent but not acknowledged can fail in several ways. Its error always matches `mqtt.ErrUnconfirmed`, since the broker may have the message. It also matches the reason, such as `context.DeadlineExceeded` or `mqtt.ErrSessionLost`.

### Subscribing

The configuration names one handler for every message the client receives. A `Router` is a handler that picks a function by topic filter.

```go
router := new(mqtt.Router)

err := router.Handle("home/+/door", func(ctx context.Context, delivery *mqtt.Delivery) {
    log.Printf("%q is %q", delivery.Topic, delivery.Payload)
})
if err != nil {
    return err
}

client, err := mqtt.New(mqtt.Config{
    Address: "broker.example.com",
    Handler: router,
})
```

`Subscribe` asks the broker for the messages:

```go
_, err := client.Subscribe(ctx, mqtt.Subscription{
    Filter: "home/+/door",
    QoS:    mqtt.AtLeastOnce,
})
```

- Handlers run one at a time, in the order the messages arrived. A slow handler does not hold up the connection.
- The client acknowledges a message when its handler returns. With `ManualAck`, call `delivery.Ack` yourself, from any goroutine.
- The client subscribes again when the broker has lost the session.
- A handler may call any method of the client.
- Up to 256 messages at QoS 1 and 2 can wait for the handler. The broker keeps the rest until you acknowledge some. `ReceiveMaximum` sets another limit.
- Nothing holds back messages at QoS 0. The client drops them while more than `MaximumQueueSize` waits for the handler.
- `Dropped` counts the messages that the client dropped, and those that match no topic filter of the `Router`.

### Keeping a Session

A session holds the subscriptions and the messages that are not acknowledged yet. By default it ends with the connection. `SessionExpiry` keeps it, so that messages at QoS 1 and 2 survive a lost connection in both directions.

```go
store, err := filestore.Open("/var/lib/sensor/mqtt")
if err != nil {
    return err
}

client, err := mqtt.New(mqtt.Config{
    Address:       "broker.example.com",
    ClientID:      "sensor-7",
    SessionExpiry: 24 * time.Hour,
    Store:         store,
})
```

| Configuration | The session outlives |
| --- | --- |
| Neither | Nothing. It ends with the connection. |
| `SessionExpiry` | A lost connection |
| `SessionExpiry` and `Store` | A lost connection and a restart of the program |

Close the store after the client has stopped.

When the broker loses the session, each message it had not acknowledged fails with `mqtt.ErrSessionLost`. The broker may have received it. The client does not send it again, since that could deliver it twice.

`Disconnect` leaves the session at the broker until it expires. `EndSession` disconnects and removes it. `CleanStart` begins with a new session in the place of the stored one.

Without a store, a program that starts again knows nothing about its earlier session, so the client has the broker discard it. Set `AdoptSession` to get the messages that arrived in the meantime. A message at QoS 2 can then arrive twice.

### Handling Errors

A refusal by the broker is a `*mqtt.ReasonError`. It has the reason code and the broker's own words. They can hold line breaks and control characters, so quote them in a log. The text of the error does that already.

```go
_, err := client.Publish(ctx, message)

if refusal, ok := errors.AsType[*mqtt.ReasonError](err); ok {
    log.Printf("refused with %s: %q", refusal.Code, refusal.Reason)
}
```

These errors report the rest. Check for them with `errors.Is`.

| Error | Returned when |
| --- | --- |
| `ErrUnconfirmed` | The message was sent but not acknowledged, so the broker may have it |
| `ErrSessionLost` | The broker lost the session before it acknowledged the message |
| `ErrConnectionLost` | The connection ended before the broker answered |
| `ErrExpired` | The message expired before it was sent |
| `ErrClosed` | The client was disconnected, or has stopped |
| `ErrUnsupported` | The broker or its protocol version does not support what the call asks for |
| `ErrRequestTooLarge` | The message or the request is larger than the broker accepts |
| `ErrTooLarge` | The same, or a packet of the broker was larger than `MaximumPacketSize` |

Some errors have no call to return to. `OnError` receives them:

- A failed attempt to connect that another attempt follows
- An error of the store while there is no connection
- A message that nobody waits for and that was not delivered
- A subscription that the broker refused after a reconnect
- A refusal of a request to subscribe or unsubscribe that arrives after its call has given up
- A received message that nobody handled, as `ErrDropped`. When there are many, only one each minute is reported.

### Connecting Through a Proxy

The client connects directly. It does not read `ALL_PROXY` or any other proxy variable. To use a SOCKS5 proxy, set `Dial` to the function from [golang.org/x/net/proxy](https://pkg.go.dev/golang.org/x/net/proxy):

```go
client, err := mqtt.New(mqtt.Config{
    Address: "broker.example.com:8883",
    TLS:     &tls.Config{},
    Dial:    proxy.Dial,
})
```

- `proxy.Dial` takes the proxy from `ALL_PROXY`, such as `socks5://proxy.example.com:1080`. Hosts in `NO_PROXY` get a direct connection.
- It supports only SOCKS5. When `ALL_PROXY` names another kind of proxy, it connects directly and returns no error.
- Connections over WebSocket use the proxy of their HTTP client instead.

### Connecting Over WebSocket

WebSocket support is a module of its own, so other programs do not depend on it.

```sh
go get github.com/nicholas-fedor/mqtt-client/websocket
```

```go
client, err := mqtt.New(mqtt.Config{
    Dial: websocket.Dialer("wss://broker.example.com/mqtt", websocket.Options{}),
})
```

- The URL takes the place of `Address`. Its scheme is `ws`, or `wss` for TLS.
- `Options.HTTPClient` holds the settings for TLS and a proxy. Leave `TLS` in the configuration empty.
- An HTTP proxy has to allow a tunnel to the port of the broker, also for `ws`. Some proxies allow only port 443.
- `Options.Header` adds fields to the HTTP request, such as a token.
- `CloseError` has the status code and the reason of a server that closes the connection because of an error.

A program for a browser, built with `GOOS=js GOARCH=wasm`, reaches a broker only this way. The module then uses the WebSocket object of the browser:

- `Options` has to stay empty, because the browser makes the HTTP request on its own. A token goes into the URL or into `Password`.
- The browser does not say why a connection fails, so `Connect` tries again after a wrong path too. Give it a context with a deadline.
- `filestore` returns an error, because a browser has no files.

### Protocol Versions

The client connects with 5.0. When the broker refuses that version, it connects again with 3.1.1. Set `Version` to `mqtt.V5` or `mqtt.V311` to use one version only. Some brokers close the connection without refusing the version. They need `mqtt.V311`.

`Connection` tells which version is in use. Options that only 5.0 has give `ErrUnsupported` on a 3.1.1 connection. The client never drops them silently.

### Testing Your Program

The `mqtttest` package has a broker for tests. It runs in the process of the test and accepts every client, message and subscription. The test looks at what the client sent:

```go
func TestReport(t *testing.T) {
    broker := mqtttest.NewBroker(t)

    client, err := mqtt.New(mqtt.Config{Dial: broker.Dial})
    if err != nil {
        t.Fatal(err)
    }

    err = client.Connect(t.Context())
    if err != nil {
        t.Fatal(err)
    }
    defer client.Disconnect(context.Background())

    report(t.Context(), client) // The code under test.

    messages := broker.Conns()[0].Received[*packet.Publish]()
    if len(messages) != 1 || messages[0].Topic != "home/door" {
        t.Errorf("the broker got %v", messages)
    }
}
```

- `Conn.Send` sends a message to a subscriber, or any other packet of a broker.
- `Broker.Answer` takes a function that refuses a client or a message, loses the connection or does not answer.
- `Conn.Done` tells when the broker has read everything from a client that has disconnected. A test needs it for messages at QoS 0.
- `Broker.Version` makes it a broker of one version, and `Broker.TLS` turns on TLS.
- `Broker.Dial` connects in memory and works with `testing/synctest`. `Broker.Listen` opens a port for a program that takes an address.
- `Broker.Serve` takes any other connection, such as one over WebSocket.

The broker does not pass messages on, and it keeps no sessions.

## Packages

| Package | Contents |
| --- | --- |
| [mqtt](https://pkg.go.dev/github.com/nicholas-fedor/mqtt-client) | The client |
| [packet](https://pkg.go.dev/github.com/nicholas-fedor/mqtt-client/packet) | Every packet of both versions, read and written in both directions, with the rules for topics |
| [filestore](https://pkg.go.dev/github.com/nicholas-fedor/mqtt-client/filestore) | Session state on disk |
| [mqtttest](https://pkg.go.dev/github.com/nicholas-fedor/mqtt-client/mqtttest) | A broker for the tests of programs that use MQTT |
| [websocket](https://pkg.go.dev/github.com/nicholas-fedor/mqtt-client/websocket) | Connections over WebSocket, in a module of its own |

`packet`, `filestore` and `mqtttest` do not import the client. Use `packet` alone to build a proxy or a protocol analyzer.

## Out of Scope

- A broker, apart from the one for tests
- MQTT 3.1 and MQTT-SN
- Payload formats, such as Sparkplug

## Versioning

Releases follow [Semantic Versioning](https://semver.org). The `websocket` module has versions of its own.

## Documentation

- [Conformance](docs/conformance.md) lists the requirements of both specifications, with the test for each.
- [Design](docs/design.md) explains how the client is built and why.
- [References](docs/references.md) lists the documents and projects the code draws on.
- [Provenance](docs/provenance.md) gives the source of each part of the code.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) covers setup, testing and the rules for changes.

## License

mqtt-client is licensed under the [Apache License 2.0](LICENSE).
