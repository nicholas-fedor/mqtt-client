# Provenance

Any source may be studied, and its algorithms and behavior adopted. Code is adapted only from sources in the public domain or under a permissive licence. The [references](references.md) list every source.

Each part of the client gets a row here in the change that adds it. The row names what the part was written from, with the licence of any code it adapts. A row without a licence adapts no code.

## Parts

| Part | Written from |
| --- | --- |
| [packet](../packet) | The specifications of MQTT 5.0 and 3.1.1. How Mosquitto refuses a version gave the exception for a short CONNACK packet. |
| Connections | The specifications of MQTT 5.0 and 3.1.1. |
| Sessions | The specifications of MQTT 5.0 and 3.1.1. |
| Publishing | The specifications of MQTT 5.0 and 3.1.1. How Mosquitto and EMQX limit the messages under way gave the default of `SendMaximum` on 3.1.1. |
| Receiving | The specifications of MQTT 5.0 and 3.1.1. |
| Reconnecting | The specifications of MQTT 5.0 and 3.1.1. Section 3.2.2.2 of 3.1.1 describes how a client gets rid of a session that it does not know. How Mosquitto saves sessions gave the rule to begin a lasting one without a clean start. |
| [filestore](../filestore) | The documentation of `fsync`, `rename` and `flock` in the Linux manual pages, and that of `CreateFile` for Windows. |
| [mqtttest](../mqtttest) | The specifications of MQTT 5.0 and 3.1.1. The documentation of net/http/httptest gave the tie to the test. |
| [websocket](../websocket) | Section 6 of the specifications of MQTT 5.0 and 3.1.1, and the documentation of coder/websocket, which the module imports. The part for browsers was written from the WebSockets Standard. The tunnel through a proxy was written from RFC 6455 and RFC 9110. How net/http opens one for TLS showed which settings apply to it. The checks of the header fields are those of golang.org/x/net/http/httpguts, which the module imports. |
