# Design

This document explains how the client is built and why.

- [Principles](#principles)
  - [Conformance First](#conformance-first)
  - [Nothing Is Dropped Silently](#nothing-is-dropped-silently)
  - [Untrusted Input](#untrusted-input)
  - [No Call Waits on a Dead Connection](#no-call-waits-on-a-dead-connection)
  - [Dependencies](#dependencies)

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
