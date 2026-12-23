# Design

This document explains how the client is built and why.

- [Principles](#principles)
  - [Conformance First](#conformance-first)
  - [Nothing Is Dropped Silently](#nothing-is-dropped-silently)
  - [Untrusted Input](#untrusted-input)
  - [No Call Waits on a Dead Connection](#no-call-waits-on-a-dead-connection)
  - [Dependencies](#dependencies)
- [Packets](#packets)
  - [Both Directions](#both-directions)
  - [Property Table](#property-table)
  - [Strict Writing and Tolerant Reading](#strict-writing-and-tolerant-reading)
  - [Reading a Packet](#reading-a-packet)
  - [Writing a Packet](#writing-a-packet)

## Principles

### Conformance First

MQTT 5.0 and 3.1.1 number their requirements. The client is measured against that list, not against the behavior of one broker. [Conformance](conformance.md) has the test for each requirement.

Where a specification leaves a choice, the client takes the one that loses no message and hides no failure.

### Nothing Is Dropped Silently

A program that asks for something the connection cannot do gets an error. That covers an option that only 5.0 has on a 3.1.1 connection, a QoS above the broker's maximum and a packet above its size limit. A message that fails after its call has returned is reported too.

### Untrusted Input

A broker can claim any length and any limit. The client allocates for the bytes that arrive and for the messages that are there, never for what a field claims.

### No Call Waits on a Dead Connection

Every call that waits ends in one of three ways:

- Its context ends.
- The connection it depends on ends.
- The broker answers, on this connection or after the session has resumed.

### Dependencies

The core module imports only the standard library, so it adds nothing to the module graph of a program that uses it. WebSocket needs a dependency, so it is a module of its own.

## Packets

The [packet](../packet) package reads and writes packets. It holds no connection and no session, and the client is only one of its users.

### Both Directions

The package has all 15 packet types in both directions, so a broker or a proxy can use it too. A reader without a version expects a CONNECT packet and takes the version from it. A reader with a version refuses one.

Both versions share the packet types. The five return codes of 3.1.1 become the reason codes that mean the same. A packet that sets something 3.1.1 does not have fails to write with `ErrUnsupported`.

### Property Table

MQTT 5.0 has 27 properties. The rules of each one are:

- The packets that can hold it
- The form of its value
- The values that are not allowed
- Whether it can appear more than once

One table holds these rules, and both reading and writing go through it. A rule is therefore in one place.

A property whose absence means something else than its zero value is a pointer. An example is Server Keep Alive, where 0 turns the keep alive off and absence keeps the client's own.

### Strict Writing and Tolerant Reading

Writing refuses every packet that the receiver would have to refuse. Reading refuses the same packets, with these exceptions:

- A reason code from 0x80 is accepted in every packet that has reason codes, also when the specification does not list it there. The operation has failed either way, and the caller learns the code.
- A Response Topic with wildcards and an unknown Payload Format Indicator are accepted. The publisher sets both, so refusing them would let one publisher close the connections of its subscribers.
- A CONNACK packet of two bytes with a return code from 1 to 5 is accepted on a 5.0 connection. Servers without 5.0 refuse the version that way.
- An AUTH packet of length 0 is accepted, because section 3.15.2.1 allows it for a success.

### Reading a Packet

The size limit is checked before the body is read. A body of up to 64 KiB gets its memory at once. A larger one starts there and gets at most four times as much each time the memory is full, so a false length costs little.

Each packet has memory of its own. The payload of a PUBLISH packet points into it, and everything else is a copy.

After an error the reader returns the same error for good. The connection has to be closed anyway, and the position in the stream can be lost.

### Writing a Packet

The length of a packet comes before its fields but is known after them. The fields are written first, and the length is then inserted in front. That moves only the header, because the payload is appended last.
