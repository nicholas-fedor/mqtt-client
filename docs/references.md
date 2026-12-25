# References

These are the sources behind the client. [Provenance](provenance.md) says which parts each one shaped.

## Standards

| Name | Document | Role |
| --- | --- | --- |
| MQTT 5.0 | "MQTT Version 5.0", OASIS Standard, 7 March 2019. <https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html> | Defines version 5.0 |
| MQTT 3.1.1 | "MQTT Version 3.1.1", OASIS Standard, 29 October 2014, also ISO/IEC 20922:2016. <https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html> | Defines version 3.1.1 |
| RFC 3629 | "UTF-8, a transformation format of ISO 10646", November 2003. <https://www.rfc-editor.org/rfc/rfc3629.html> | Defines the encoding of strings |
| RFC 6455 | "The WebSocket Protocol", December 2011. <https://www.rfc-editor.org/rfc/rfc6455.html> | Defines the transport of the `websocket` module |
| RFC 9110 | "HTTP Semantics", June 2022. <https://www.rfc-editor.org/rfc/rfc9110.html> | Defines how an HTTP proxy opens a tunnel |
| WebSockets Standard | "WebSockets", WHATWG Living Standard. <https://websockets.spec.whatwg.org/> | Defines the WebSocket object of a browser |

## Brokers

| Name | Source | Role |
| --- | --- | --- |
| Eclipse Mosquitto | <https://github.com/eclipse-mosquitto/mosquitto> | How a broker refuses a protocol version, which sessions it saves and how many messages it takes at once |
| EMQX | <https://github.com/emqx/emqx> | How many messages at QoS 2 a broker takes before it closes the connection |
| NATS Server | <https://github.com/nats-io/nats-server> | How a broker without 5.0 answers over TCP and over WebSocket |

## Libraries

| Name | Source | Role |
| --- | --- | --- |
| coder/websocket | <https://github.com/coder/websocket> | Carries the connections of the `websocket` module |
| golang.org/x/net/http/httpguts | <https://pkg.go.dev/golang.org/x/net/http/httpguts> | Tells which fields the HTTP client can send |
| golang.org/x/net/idna | <https://pkg.go.dev/golang.org/x/net/idna> | Converts the name of a proxy to ASCII |
| net/http | <https://github.com/golang/go/tree/master/src/net/http> | Which settings of a transport apply to a proxy |
| net/http/httptest | <https://pkg.go.dev/net/http/httptest#NewTestServer> | How a server for a test belongs to that test and ends with it |

## Operating Systems

| Name | Document | Role |
| --- | --- | --- |
| Linux manual pages | `fsync(2)` <https://man7.org/linux/man-pages/man2/fsync.2.html>, `rename(2)` <https://man7.org/linux/man-pages/man2/rename.2.html> and `flock(2)` <https://man7.org/linux/man-pages/man2/flock.2.html> | How a file reaches the disk, replaces another one and is locked |
| `CreateFile` | "CreateFileW function (fileapi.h)", Microsoft. <https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilew> | How a file is opened for one program only |
