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
- [Connections](#connections)
  - [Choosing the Version](#choosing-the-version)
  - [Opening a Connection](#opening-a-connection)
  - [Reading and Writing](#reading-and-writing)
  - [Noticing a Dead Connection](#noticing-a-dead-connection)
  - [Ending a Connection](#ending-a-connection)
  - [Authenticating](#authenticating)
  - [Connecting Through a Proxy](#connecting-through-a-proxy)
  - [Connecting Over WebSocket](#connecting-over-websocket)
  - [Connecting From a Browser](#connecting-from-a-browser)
- [Sessions](#sessions)
  - [Decisions Without Goroutines](#decisions-without-goroutines)
  - [Changes Before Packets](#changes-before-packets)
  - [Order](#order)
  - [After a Lost Connection](#after-a-lost-connection)
  - [After a Lost Session](#after-a-lost-session)
  - [Messages From the Broker](#messages-from-the-broker)
- [Publishing](#publishing)
  - [Mistakes and Refusals](#mistakes-and-refusals)
  - [One Queue](#one-queue)
  - [Whose Memory a Message Has](#whose-memory-a-message-has)
  - [How Many Messages Are Under Way](#how-many-messages-are-under-way)
  - [When a Call Gives Up](#when-a-call-gives-up)
- [Receiving](#receiving)
  - [One Handler at a Time](#one-handler-at-a-time)
  - [Messages That Wait](#messages-that-wait)
  - [Subscribing](#subscribing)
- [Reconnecting](#reconnecting)
  - [Which Errors End an Attempt](#which-errors-end-an-attempt)
  - [Waiting Between Attempts](#waiting-between-attempts)
  - [Calls Without a Connection](#calls-without-a-connection)
  - [Whose Session It Is](#whose-session-it-is)
  - [Sessions in a Store](#sessions-in-a-store)
  - [Ending a Session](#ending-a-session)
- [Session Files](#session-files)
  - [One Journal](#one-journal)
  - [Torn Writes and Damage](#torn-writes-and-damage)
  - [One Program at a Time](#one-program-at-a-time)
- [Test Broker](#test-broker)
  - [Tied to a Test](#tied-to-a-test)
  - [A Script Instead of a Broker](#a-script-instead-of-a-broker)
  - [Reading and Writing Apart](#reading-and-writing-apart)

## Principles

### Conformance First

MQTT 5.0 and 3.1.1 number their requirements. The client is measured against that list, not against the behavior of one broker. [Conformance](conformance.md) has the test for each requirement.

Where a specification leaves a choice, the client takes the one that loses no message and hides no failure.

### Nothing Is Dropped Silently

A program that asks for something the connection cannot do gets an error. That covers an option that only 5.0 has on a 3.1.1 connection, a QoS above the broker's maximum and a packet above its size limit. A message that fails after its call has returned is reported too.

A packet of the broker can also be too large, namely for the client. That ends the connection, and a call that waits gets the reason. An error for a packet that is too large therefore does not tell whose packet it was. Only `ErrRequestTooLarge` says that the call itself asked for too much.

### Untrusted Input

A broker can claim any length and any limit. The client allocates for the bytes that arrive and for the messages that are there, never for what a field claims.

A broker also chooses the words that explain a refusal and the names in its certificate. Other clients choose topics. All of these end up in the text of errors, which programs write to their logs. That text escapes line breaks and control characters, and it cuts what others wrote after 500 characters. Nobody can add a line to a log that way or control the terminal that shows it. The fields of an error keep the words as they came.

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

## Connections

### Choosing the Version

The client tries 5.0 first. It tries 3.1.1 only when the broker refuses the version in so many words. A connection that closes without a CONNACK packet is an error and no reason to fall back. A wrong port or a broken proxy looks the same, and a second attempt with other rules would hide that.

The version that worked is the first one for the next connection. A version in the configuration is the only one.

The options that only 5.0 has still go into the CONNECT packet of 3.1.1. Writing the packet then fails, so none of them can be lost on the way. The limits that the client keeps on its own side are left out instead, since they hold without the broker.

### Opening a Connection

One limit covers the whole attempt. That includes the credentials function, the TLS handshake and a second attempt with the other version. When it passes, the connection is closed, which ends any read or write. Deadlines on the connection would not do, because a connection from the dial function can lack them.

A refusal by the broker returns at once with its reason code. A broker can refuse a client before it has read the whole CONNECT packet, and the write then fails. The client still reads the answer, for up to a second, because it says more than the failed write.

A broker can accept the client at the moment when the client gives up. It would then publish the will of a client that never got to work. The client therefore sends a DISCONNECT packet before it closes, unless the broker does not have the CONNECT packet yet. Both versions allow that before the CONNACK packet. A broker that does not read gets a second for it.

### Reading and Writing

The [link](../internal/link) package runs each connection with a goroutine that reads and one that writes. The one that reads waits for nothing but the connection. If it waited for the writer, a broker that stops reading until its own packets are read would bring both sides to a halt.

Packets for the broker go through a buffer. The writer takes all of it in one write, so small packets share a system call. A write always holds whole packets. That lets a transport with message boundaries carry them.

### Noticing a Dead Connection

A timer sends a PINGREQ packet after three quarters of the keep alive in which the client sent nothing or the broker sent nothing. The broker then has the ping timeout to send something. Any bytes will do, because a broker that is sending is alive.

A large message on a slow connection can hold up the PINGREQ packet. The broker therefore gets extra time in proportion to the size of the write that is under way, at 4 KiB per second. When the PINGREQ packet is in that write itself, the ping timeout starts at the end of the write.

### Ending a Connection

The first reason for the end of a connection is the one that counts. What follows from it, such as an error of a closed connection, does not replace it. It does not hold back a DISCONNECT packet that waits to be written either.

A write often fails because the broker has just ended the connection. The client may not have read its DISCONNECT packet by then, and that says more than the failed write. It can report that another client has taken over the session, which has to stop this one. The client therefore reads on after a failed write, for up to a second. A TLS alert, the reason of a WebSocket server and a packet that breaks a rule count too. If the read finds only that the connection broke, the error of the write is the one that counts. The same is true when the client itself ends the read after that second. The same rule holds after a failed CONNECT packet. Of the packets that the client can read, only a refusal counts there.

The connection is no longer open during that second, because the client can send nothing more. A message that arrives does not go to the handler. The client could not acknowledge it, so a broker that resumes the session would send it again after the application has acted on it. A message at QoS 0, or of a session that ends with the connection, is lost. A confirmation from the broker still counts. A new `Reauthenticate` fails, and one that is under way cannot end the wait for the reason.

When the client ends a connection, the DISCONNECT packet is the last one. The client then waits up to a second for the broker to close. Closing first can reset the connection while the broker still sends, and the reset can destroy the packet before the broker reads it. The broker would then publish the will.

When the application ends the connection, every call that waits fails at once. The acknowledgements that are ready still go out before the DISCONNECT packet, because the application has dealt with those messages. Messages that wait in the queue do not.

When the broker breaks the protocol, 5.0 lets the client say so in the DISCONNECT packet. 3.1.1 has only the packet for a normal end, which would withdraw the will. The client then closes without one.

### Authenticating

The application supplies the method of an enhanced authentication, and the client carries the data. An exchange never overlaps another one, so a method can keep state without a lock.

A broker that accepts the client without naming the method has skipped the authentication. The client refuses that connection, because a method such as SCRAM also proves the identity of the broker.

### Connecting Through a Proxy

The client connects directly and reads no proxy variables. The standard library uses a proxy only for HTTP requests, so the client would need a dependency or a SOCKS5 client of its own. A dial function covers it instead, and the application decides where the settings of the proxy come from.

### Connecting Over WebSocket

The `websocket` module only makes a dial function, and the client sees an ordinary connection. Neither one imports the other, so each can be updated on its own.

The packets of a write go out as one binary message, or as several of up to 16 KiB. The answer to a ping of the server has to wait for the end of a message, and one large message on a slow connection would hold it up for too long. Both specifications allow a packet to begin in one message and end in the next. The broker can do that too, so a read does not show where a message ends.

A read returns at most 4 KiB. The library underneath fills the whole buffer first, and a large message on a slow connection would look like a broker that sends nothing.

A server that does not select the `mqtt` subprotocol speaks WebSocket for some other purpose. The specifications ask this of the server, and the client checks it before it sends a password there.

WebSocket has a closing handshake of its own. The client closes a connection only when it is done with it, so it waits no longer than a second for the server. It then closes the network connection. A server that never sends the rest of a message could hold up a read for ever otherwise.

A server that closes the connection because of an error sends a status code and a reason. The module returns them as a `CloseError`, so a program does not depend on the library underneath. The library refuses writes before the read that gets the reason returns. The client would then report a failed write and not the reason, for example after a message that is too large for the server. A write that fails therefore waits up to a second for that read. It never waits past its deadline.

The connection starts as an HTTP request, and the server can redirect it. The client does not follow a redirect from TLS to a URL without it, because the password would then go over the network in the clear. The application can refuse other redirects. The next attempt would get the same one, so a refusal ends the attempts of `Connect`. It tries again when the error of the application says that it can pass. It also does so when the application could not decide, such as after a timeout. The errors of the request do not hold the URL, since that can have a token.

The HTTP client tells the target of a redirect the whole URL that led there, in the `Referer` field. The module leaves that field out, because the URL can have a token and a broker has no use for the field. One that the application sets stays as it is.

A server can copy the URL into its answer, for example into the target of a redirect. When the client cannot read an answer, the error therefore only says so and does not quote it. The client then tries again, because an answer looks the same when the connection breaks in the middle of a line. A redirect to an invalid URL counts as a refusal with the status code of the redirect. The answer of a proxy to the request for a tunnel can hold the password for that proxy, so the same applies there.

An error from the code of the application stays as it is, because it can decide about the next attempt. It can quote the answer. Such code can be a function of an `*http.Transport`, a hook of a trace or another HTTP transport, even one that wraps an `*http.Transport`. A connection of the application can also fail in the middle of an answer. Its error stays when it comes from the network or says whether another attempt is of any use. `Connect` does not try again after a permanent one.

The application can set fields of the request, such as a token or another host. HTTP does not care about the spelling of a field name, but the HTTP client of the standard library finds only the usual one. It would send its own `Host` field next to one that is spelled `host`, and servers refuse that. The module therefore gives the fields that the HTTP client handles itself, such as `Host` and `User-Agent`, their usual spelling when it sends a request. It does the same for `Proxy-Authorization`, which it handles on its own. All others keep theirs, because a server can want a certain spelling. The change comes after the functions of the application that check a redirect or choose the proxy. They find its own spelling, and can add fields in any.

A `Host` field with a scheme or a path is not a host. The HTTP client of the standard library would send an empty field instead, without notice. The answer of the server would then not point to the mistake, so the module refuses such a field before the first request.

An HTTP proxy opens a tunnel to the server, as RFC 6455 recommends. The HTTP client of the standard library asks for one only when the connection uses TLS. Otherwise it hands the request itself to the proxy, and many proxies do not pass on the fields that ask for WebSocket. With TLS its error for a refusal has no status code, so a wrong password for the proxy would look like a failure that passes. It also takes an interim answer of the proxy for a refusal. The module therefore opens the tunnel for both schemes on its own. This takes the transport of the standard library, because the module cannot know the proxy of another one. The module chooses the proxy itself, so it sends the request with a copy of that transport. The copy for a proxy leaves out the functions of the application that dial with TLS, because they would connect to the server past the tunnel. A transport counts the connections for its `MaxConnsPerHost` limit on its own, and for each proxy separately. Requests that run at the same time therefore share the copy for their proxy. The other requests of the application do not count there. This is also the case without a proxy. The transport of the application would ask its function for the proxy a second time, and the answer can be another one. An application that needs one limit for all requests has to keep it itself. An attempt that ends also ends its dial, which would keep its place in the limit otherwise. A proxy that refuses the tunnel counts like a server that refuses the connection, so a wrong password for the proxy ends the attempts of `Connect`.

The application can set the password for the proxy as a field of the request. RFC 9110 makes this field only for the next proxy, but some gateways in front of a server read it too. It therefore belongs to the receiver of the first request, which is the proxy of a tunnel or the server. A redirect can lead to a request with another proxy or without one, and that request goes without the field.

### Connecting From a Browser

A browser gives a program no network connection, only its WebSocket object. The `websocket` module talks to that object itself. The library underneath can do that too, but it drops the last messages when the server closes the connection right after them. A broker that refuses a client does just that, and the client would never learn the reason. A connection that opens after its attempt has timed out would also stay open.

The object hands over whole messages at any time, while the client reads a stream. A pipe stands between them. The client gets every byte that arrived before the end of the connection, and only then the reason for the end. Nothing can hold back the server, so the connection ends when more than 16 MiB of several messages wait for the pipe. A message of any size can wait on its own, because the browser has all of it in memory already. The limit leaves out what the pipe is handing over to the client. That is up to 16 MiB too, or one message of any size.

The object takes any amount of data and never makes a program wait. A fast publisher on a slow connection would fill the memory, and a ping behind all that data would reach the broker too late. A write therefore waits while more than 16 KiB are in the browser. The browser has no event for that, so the module looks every 10 milliseconds. When everything has gone out by the next look, the limit doubles, up to 256 KiB. A small limit that stays the same would slow down a page in the background, where the browser allows only about one look each second.

The writes go through a pipe of their own. It closes as soon as the connection ends, so a write that waits returns at once with the number of bytes that the browser has taken. The other pipe stays open until the client has read the last message. That one can hold the reason for the end, such as the refusal of a large CONNECT packet.

The browser owns the HTTP request, so a program cannot add a header field or choose another HTTP client. The dial function returns an error for either one. A token that is ignored without notice would be harder to find.

The browser hides the reason why a connection fails, so that a page cannot explore the network of its user. The client cannot tell a wrong path from a broker that is starting up, and it tries again after both.

## Sessions

### Decisions Without Goroutines

The state in the [session](../internal/session) package decides what to send and what a packet from the broker means. It has no goroutine, no lock and no connection, and it gets the time as an argument. A test can therefore run thousands of broken connections in a second and repeat each one exactly.

The session around it holds the lock and the store. Waiting is left to the call. A message has a channel that closes when its outcome is known, and the call that waits watches that channel, its context and nothing else.

### Changes Before Packets

A packet can promise something that has to survive a restart. A PUBREC packet promises that the client has the message. A PUBLISH packet at QoS 1 uses a packet identifier that nothing else may take. The state hands out each batch of packets together with the changes behind them. The session stores the changes first, and the client writes the packets after that.

One batch has one set of changes, so a store that flushes to the disk does so once for up to 64 KiB of packets. A message at QoS 1 that a batch sends and an earlier answer that it follows share that flush.

### Order

Messages go out in the order of the calls, at every QoS. A message that the broker's Receive Maximum holds back therefore holds up a later one at QoS 0 too. Nothing else waits for it. Acknowledgements go out first, then requests, then messages.

Acknowledgements for QoS 1 keep the order in which the messages arrived. So do those for QoS 2. An application can acknowledge a later message first. The client then sends the packet when its turn comes.

### After a Lost Connection

When the broker resumes the session, everything that it did not acknowledge is sent again before anything new. Each packet keeps its packet identifier. A SUBSCRIBE or UNSUBSCRIBE packet is not part of the session, so it is sent as a new request if its caller still waits.

The limits of the new connection can differ. A message that it cannot carry, for example because it is too large now, fails. At QoS 2 the broker may have the message already. The client then ends the exchange with a PUBREL packet, so that the broker does not take a later message with the same packet identifier for a repetition.

### After a Lost Session

When the broker has no session, the client cannot know whether the broker had received an unacknowledged message. Sending it again could deliver it twice, and dropping it could lose it. Only the application can weigh that. Such a message fails with an error that says that it may have arrived.

A subscription has no such risk. The client asks for each one again before it sends anything else.

### Messages From the Broker

The broker can send a message again after a lost connection. At QoS 2 the client recognizes it by its packet identifier until the exchange is over, so the application gets it once. While the application still works on a message at QoS 1, the client recognizes its repetition too. The acknowledgement then goes to the new connection.

A broker that sends more unacknowledged messages than Receive Maximum allows breaks the protocol, and the connection ends. That limit is what bounds the memory for them. Acknowledgements that the broker does not read are limited to 1 MiB.

## Publishing

### Mistakes and Refusals

A message with a mistake, such as a wildcard in its topic, fails in the call. It does not wait for a connection first. Some reasons are not known until the client is connected. The broker can refuse retained messages, accept only small packets or have only 3.1.1. The client checks each message against the connection right before it writes the packet, and a message that does not fit fails there.

### One Queue

All messages go through one queue, also those at QoS 0. The queue has a limit in bytes, because the number of messages says little about their memory. When it is full, the next call waits for room. The calls get their turn in the order in which they came, so a small message does not overtake a large one that waits. An empty queue takes a message of any size.

### Whose Memory a Message Has

`Publish` waits for the outcome, so the message in the queue uses the memory of the caller. The client copies it only when the call gives up on a message that was sent, because that one may have to be sent again. `PublishAsync` returns before the message is sent. It copies the message first.

### How Many Messages Are Under Way

A 5.0 broker says how many messages at QoS 1 and 2 it takes before it has acknowledged them. A 3.1.1 broker has such a limit too and cannot tell. Above it, one widely used broker loses messages that it has acknowledged, and another ends the connection. After a reconnect the client would send the same messages and run into the limit again. On 3.1.1 it therefore sends no more than 20 at once, which is the lowest of the usual limits. An application that knows its broker can set another number.

### When a Call Gives Up

The end of the context takes a message out of the queue. A message that was sent cannot be taken back, since the broker may have it. The call then returns `ErrUnconfirmed`, and the exchange goes on without it. If the message fails later, nobody waits for the error, so it goes to `OnError`.

A call that subscribes or unsubscribes gives up in the same way. It returns the refusals that have arrived, and a later one goes to `OnError`.

A `Publication` differs in that its message never depends on a context. The end of a wait changes nothing for the message, and the outcome stays available.

## Receiving

### One Handler at a Time

All messages go to one handler, one at a time and in the order in which they arrived. MQTT promises that order for each topic, and handlers that run side by side would lose it. An application that wants more speed can start goroutines of its own and acknowledge the messages from there.

The handler runs in a goroutine of its own, so the connection stays alive however long it takes. The queue belongs to the client and not to a connection. The messages that wait are still handled after the connection is lost. 

After `Disconnect` no further message goes to the handler. The client does not acknowledge those that wait, so a broker that keeps the session sends them again. Disconnecting does not wait for a handler that is running, because that handler may be the one that disconnects. When the client stops for another reason, the messages that wait count as dropped. The context of the handler ends once the connection is closed. A handler can therefore disconnect with its own context, and the broker still gets the DISCONNECT packet. When a handler gives up at the end of its context, its message is not acknowledged.

### Messages That Wait

Receive Maximum bounds the messages at QoS 1 and 2. The broker stops sending when that many are not acknowledged, and it keeps the rest. The protocol sets 65,535 when the client names no limit, so the client names 256. A limit in bytes on top would have to end the connection, and the broker would then send the same messages again.

Nothing in the protocol holds back messages at QoS 0. When the handler does not keep up, the client drops the newest of them, as the QoS permits. The application learns of one message each minute, and a counter has all of them. An error for each would add to the load that caused it.

3.1.1 has no Receive Maximum. How many messages at QoS 1 and 2 can wait is then up to the broker.

### Subscribing

A SUBSCRIBE packet has one Subscription Identifier for all of its topic filters. One call can still ask for several, and the client then sends more than one packet. The answers come back in the order of the subscriptions.

A client without a handler cannot subscribe, since the messages would go nowhere. It can still get messages from an earlier session. The client acknowledges those, because the broker would otherwise keep them for ever. They count as dropped, and the application learns of it. The same holds for a message that matches no topic filter of a `Router`.

## Reconnecting

### Which Errors End an Attempt

`Connect` tries again after an error of the network, a broker that does not answer, and a refusal that says that the broker is too busy. Nothing has to change for the next attempt to succeed. A wrong password, a certificate that does not check out or a server that does not speak MQTT needs someone to act, so the call returns at once.

A port that does not fit the TLS setting is a common mistake, so the error names it. A broker that answers a plain CONNECT packet with a TLS alert proves the mistake, and the call returns at once. Many brokers close the connection without a byte instead. A broker that is starting up does the same, so the client tries again, and the error only says that the broker may expect TLS or may not. It leaves the hint out in two cases:

- The broker has answered the client before, in MQTT or with a finished TLS handshake.
- The client itself does not use TLS, and a dial function returned something other than a TCP connection. Such a connection can have TLS of its own.

Only CONNACK and AUTH packets can answer a CONNECT packet. When the first byte belongs to neither, the server does not speak MQTT, and the client reads no further. A mail server's greeting, for example, looks like the start of a long PUBLISH packet, and the client would wait for the rest of it.

A dial function can know more about an error than the client. Its error can therefore say whether another attempt is of any use, and `Connect` believes it. Over WebSocket, a wrong path gives status 404 and ends the attempts of `Connect`.

After the first connection the client tries again after every error, also after one of the dial function that says that another attempt is of no use. The broker has accepted it before, so a refusal can be the fault of a broker that is starting up. Each failed attempt goes to `OnError`. An application that wants to stop after such an error can do so in `Retry`. `IsTemporary` gives it the rule of the first `Connect`. A lost connection counts as temporary whatever the reason code, because the next attempt shows whether the broker still accepts the client.

One reason always stops the client. When another client has taken over the session, coming back would throw that one off, and the two would take turns for ever.

### Waiting Between Attempts

The wait is a second at first, doubles with each failure and stays at a minute. Up to half of it is left to chance, so that many clients do not come back in the same moment after a broker restarts.

A connection counts as a success only after a minute. A broker can accept a client and end the connection right after that, for example because of a message that it does not like. Starting again with a short wait each time would then load both sides without an end.

### Calls Without a Connection

A call that publishes or subscribes waits for the next connection. When its context ends first, the error also has the reason why there is no connection. A timeout alone would hide a password that has expired.

### Whose Session It Is

The broker and the client each hold a part of a session. The two parts belong together, so the client does not go on with a session of which it has no part. When the broker resumes one, the client leaves, connects once to discard it, and starts again.

A clean start would avoid that detour, but it does not suit a session that is to last. In 3.1.1 such a session ends with its connection. In 5.0 it can have an expiry, yet a widely used broker does not save it and loses it when it restarts. The client therefore asks for a clean start only when the session ends with the connection.

The answer to a CONNECT packet can get lost. A broker that has just restarted without its sessions has then made a new one, and resumes it at the next attempt as if nothing had happened. The client would wait for messages that never come. After a CONNECT packet without an answer it therefore renews its subscriptions, even when the broker resumes the session. In 5.0 it asks for the retained messages only if the subscription is new. In 3.1.1 they can come twice.

For the same reason the client picks its own client identifier for a session that is to last. If the broker picked it, a lost answer would leave a session that nobody can name.

`AdoptSession` is for a program without a store that wants the messages of the time when it was not running. The client has no record of the messages at QoS 2 that an earlier run received, so one of them can arrive twice. The application has to accept that, and the client does not do it on its own.

### Sessions in a Store

The writer hands the changes to the store before it writes the packets behind them. When the store fails, nothing of that batch is written and the connection ends. The changes stay in memory, and the next connection starts with them.

A message at QoS 2 is in the store as soon as the application has acknowledged it. The PUBREC packet can have to wait for an earlier message or for the next connection. A later run of the program does not get the message again, even if this one ends before that.

The session belongs to a client identifier. A store that holds the session of another one is an error, because its messages would reach the broker under the wrong name.

A clean start discards the stored session, also one with records that cannot be read. The broker discards its part only for the same client identifier. The client therefore takes the identifier from its record first, and damage to other records does not matter.

### Ending a Session

5.0 can end a session with the DISCONNECT packet. In 3.1.1, and when there is no connection, it takes a connection with a clean start. That connection carries no will, since its only purpose is to end. The client forgets its own part last. After an error both parts are still there, and the call can be repeated.

## Session Files

### One Journal

The [filestore](../filestore) package appends each set of changes to one file and flushes it to the disk. A file for each message would need two flushes, one for the file and one for its directory. It would also leave a set of changes half done after a crash.

The file is written anew when it is larger than 1 MiB and more than half of it is out of date. The new file replaces the old one in one step.

### Torn Writes and Damage

A crash can cut the last write short. That write had not returned, so nothing was sent on the strength of it, and the store drops it. Damage anywhere else is an error. A smaller session would look intact, and the messages in the lost part would be gone without a trace.

The two are told apart by what follows. After a write that was cut short there is no intact one, because each write is on the disk before the next one starts.

Checksums start from a random value that each file has of its own. The remains of an older file in the same place on the disk, or a journal inside a message, therefore never pass for a part of this one.

### One Program at a Time

Two programs with one session would use the same packet identifiers for different messages. The store locks its directory for as long as it is open. The operating system releases the lock when the program ends, however it ends.

## Test Broker

### Tied to a Test

The [mqtttest](../mqtttest) package follows `httptest.NewTestServer`, which takes the test. The broker can then clean up after itself, and it can fail the test. It does so when the client sends a packet that breaks a rule of the protocol, and when the test sends one. Without this, both would only show as a client that waits for an answer. The reason for a failed handshake of TLS goes into the log of the test, because TLS does not tell it to the client.

The [packet](../packet) package serves both sides, so it does not know which side a packet comes from. The broker does, and it checks the rules for one side itself. An example is a Subscription Identifier, which only a broker can send with a message.

The reader of `packet` also tolerates [a few mistakes](#strict-writing-and-tolerant-reading), because a client has to put up with a faulty server. A client under test gets no such tolerance. The broker writes each packet again and reports what `packet` refuses to write.

At the end of the test the broker closes every connection and waits for its goroutines. None of them can then report to a test that is over, and a bubble of `testing/synctest` can end.

### A Script Instead of a Broker

The broker does not pass messages on, and it keeps no sessions. A test of a program asks what the program sends and how it reacts. For that the test has to control each answer, and a broker that decides for itself would be in the way. The usual answers accept everything, so a test only writes the one that it is about.

`Conn.Send` sends both answers and messages, so there is one way to reach a client. A function that returns the answers would need a second way for the messages.

A broker that speaks only one version refuses the other one in the format of 3.1.1. This is how Mosquitto refuses a version.

`Conns` lists a connection once the broker has let its client in. A client that speaks both versions tries 5.0 first, so a broker of 3.1.1 refuses its first connection. If that one were in the list, the test would look at the wrong one. A connection that has only been opened is not in the list either, because nobody can tell yet whether the broker will refuse it.

The package does not import the client, so it works with any other one. The tests of this client do not use it. It reads and writes with `packet`, as the client does, so a mistake there would be on both sides and stay hidden. These tests compare bytes instead.

### Reading and Writing Apart

A connection in memory has no buffer, so a write waits for the other side to read. A broker that writes an answer before it reads on could wait for a client that is writing itself. One goroutine therefore reads and another one writes. What waits to be written has no limit, so a test can send without thinking about when the client reads.

The queue of the writer lies below TLS, because TLS also writes on its own. A client with a certificate can send its CONNECT packet while the broker still writes a session ticket, or the alert that refuses the certificate.

`Conn.Close` lets the writer finish first. A test can then answer a packet and lose the connection right after it, and the client always gets the answer. The end of the test does not wait for a client to read, and drops what is left.

TCP needs one more step. It resets a connection that is closed while the client still sends, and the client then loses what it has not read. The broker therefore ends only its own direction at first. The client sees the end and closes the connection, and then the broker does too. A connection over WebSocket cannot end in one direction, so a client that is still sending can lose the end of a large packet there.

When a write fails, the client has gone. Packets that it sent before can still be there to read. A failed write therefore does not close the connection, and the reader goes on until there is nothing more.

After the last packet of a client the reader discards what follows. A client can still write then, for example because TLS says goodbye at the end. Over a connection without a buffer, it would otherwise wait for a broker that no longer reads.
