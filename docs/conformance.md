# Conformance

MQTT 5.0 and 3.1.1 number their requirements, such as `MQTT-3.1.2-20`. Section 7.1.2 of each says that a conforming client meets every requirement that is not one for servers only. This page sorts the requirements into the two groups.

| Version | Requirements | For a client | For servers only |
| --- | --- | --- | --- |
| 5.0 | 251 | 134 | 117 |
| 3.1.1 | 141 | 73 | 68 |

The counts come from the requirements lists in the appendices of both documents.

The number of a requirement is that of its section followed by its place in the section. `MQTT-3.1.0-2` is section 3.1.0, requirement 2.

## Requirements for a Client

Each row names the tests that fail when the client breaks the requirement.

### MQTT 5.0 for a Client

| Section | Requirements | Tests |
| --- | --- | --- |
| 1.5.4 | 1, 2 | `TestValidateString` |
| 1.5.4 | 3 | `TestReadKeepsAByteOrderMark` |
| 1.5.5 | 1 | `TestVarint`, `TestSizes` |
| 1.5.7 | 1 | `TestPropertiesRefusedOnRead`, `TestPropertiesRefusedOnWrite` |
| 2.1.3 | 1 | `TestReadRefusesTheHeader` |
| 2.2.1 | 2 | `TestPublish` |
| 2.2.1 | 3 | `TestIdentifiers`, `TestExchange` |
| 2.2.1 | 5 | `TestPublishAtLeastOnce`, `TestPublishExactlyOnce`, `TestReceive` |
| 2.2.2 | 1 | `TestPropertiesRefusedOnRead`, `TestPublish` |
| 3.1.0 | 1 | `TestClientConnectAndDisconnect` |
| 3.1.2 | 1 | `TestConnect`, `TestConnectRefusedOnRead` |
| 3.1.2 | 4 | `TestSessionEndsWithTheConnection`, `TestConnectDiscardsAnUnknownSession` |
| 3.1.2 | 9, 16 to 19 | `TestConnect`, `TestConnectRefusedOnRead` |
| 3.1.2 | 11 to 13 | `TestConnectRefusedOnRead`, `TestConnectRefusedOnWrite` |
| 3.1.2 | 20, 21 | `TestKeepAlive`, `TestKeepAliveAfterASlowAnswer` |
| 3.1.2 | 23 | `TestResend`, `TestReceiveTwice`, `TestSessionGoesOn` |
| 3.1.2 | 30 | `TestAuthentication` |
| 3.1.3 | 1, 3 | `TestConnect`, `TestConnectRefusedOnRead` |
| 3.1.3 | 2 | `TestStoreKeepsTheSession`, `TestStoreRefused` |
| 3.1.3 | 4 | `TestConnectRefusedOnRead`, `TestConnectRefusedOnWrite` |
| 3.1.3 | 11, 12 | `TestConnectRefusedOnWrite`, `TestValidateString` |
| 3.2.2 | 4 | `TestConnectBadAnswer`, `TestConnectDiscardsAnUnknownSession` |
| 3.2.2 | 5 | `TestLostSession` |
| 3.2.2 | 11, 14 | `TestSendRefused` |
| 3.2.2 | 15 | `TestReauthenticateAboveTheLimit` |
| 3.2.2 | 17, 18 | `TestSendAliases`, `TestAliasesWithout` |
| 3.2.2 | 21 | `TestKeepAlive` |
| 3.3.1 | 1 | `TestResend` |
| 3.3.1 | 2, 4 | `TestPublishRefusedOnRead`, `TestPublishRefusedOnWrite` |
| 3.3.1 | 3 | `TestSendOrder`, `TestResend` |
| 3.3.2 | 1 | `TestPublish`, `TestPublishRefusedOnRead`, `TestPublishRefusedOnWrite` |
| 3.3.2 | 2 | `TestPublishRefusedOnRead`, `TestPublishRefusedOnWrite` |
| 3.3.2 | 7 | `TestReceiveAlias`, `TestSendAliases` |
| 3.3.2 | 8 | `TestFormRefusedOnRead` |
| 3.3.2 | 9 | `TestSendAliases`, `TestAliasesWithout` |
| 3.3.2 | 10 | `TestReceiveAlias` |
| 3.3.2 | 13, 14, 19 | `TestFormRefusedOnWrite` |
| 3.3.4 | 1 | `TestReceive`, `TestConsume` |
| 3.3.4 | 6 | `TestPublish` |
| 3.3.4 | 7, 8 | `TestSendOrder` |
| 3.4.2 | 1 | `TestReasonCodePackets` |
| 3.4.2 | 2, 3 | `TestReceiveReasonTooLong` |
| 3.5.2 | 1 | `TestReasonCodePackets` |
| 3.5.2 | 2, 3 | `TestReceiveReasonTooLong` |
| 3.6.1 | 1 | `TestAck`, `TestReadRefusesTheHeader` |
| 3.6.2 | 1 | `TestReasonCodePackets` |
| 3.6.2 | 2, 3 | `TestPublishExactlyOnce` |
| 3.7.2 | 1 | `TestReasonCodePackets` |
| 3.7.2 | 2, 3 | `TestReceive` |
| 3.8.1 | 1 | `TestSubscribe`, `TestReadRefusesTheHeader` |
| 3.8.3 | 1 | `TestSubscribeRefusedOnWrite`, `TestValidateTopicFilter` |
| 3.8.3 | 2, 4 | `TestSubscribeRefusedOnRead`, `TestSubscribeRefusedOnWrite` |
| 3.10.1 | 1 | `TestUnsubscribe`, `TestReadRefusesTheHeader` |
| 3.10.3 | 1, 2 | `TestUnsubscribeRefusedOnRead`, `TestUnsubscribeRefusedOnWrite` |
| 3.14.1 | 1 | `TestReadRefusesTheHeader`, `TestTransportEnds` |
| 3.14.2 | 1 | `TestReasonCodePackets` |
| 3.14.2 | 3, 4 | `TestTransportEnds` |
| 3.14.4 | 1 | `TestTransportEnds` |
| 3.14.4 | 2 | `TestClientConnectAndDisconnect`, `TestTransportEnds` |
| 3.15.1 | 1 | `TestReadRefusesTheHeader`, `TestTransportEnds` |
| 3.15.2 | 1 | `TestReasonCodePackets` |
| 3.15.2 | 2, 3 | `TestAuthentication` |
| 4.1.0 | 1 | `TestExchange` |
| 4.2.0 | 1 | `TestConnectOverTCP` |
| 4.3.1 | 1 | `TestSendOrder` |
| 4.3.2 | 1 to 3 | `TestPublishAtLeastOnce`, `TestExchange` |
| 4.3.2 | 4, 5 | `TestReceive`, `TestExchange` |
| 4.3.3 | 1 to 5 | `TestPublishExactlyOnce`, `TestExchange` |
| 4.3.3 | 6 | `TestResend`, `TestResendAnswered` |
| 4.3.3 | 7 | `TestMessageExpiry` |
| 4.3.3 | 8, 11 | `TestReceive`, `TestExchange` |
| 4.3.3 | 9 | `TestReceiveRefused` |
| 4.3.3 | 10, 12 | `TestReceiveTwice` |
| 4.3.3 | 13 | `TestConsumeSlowly` |
| 4.4.0 | 1 | `TestResend`, `TestExchange` |
| 4.4.0 | 2 | `TestPublishRefused` |
| 4.5.0 | 2 | `TestConsumeWithoutAHandler` |
| 4.6.0 | 1, 4 | `TestResend`, `TestExchange` |
| 4.6.0 | 2, 3 | `TestReceiveOrder`, `TestExchange` |
| 4.7.0 | 1 | `TestValidateTopicName` |
| 4.7.1 | 1, 2 | `TestValidateTopicFilter`, `TestMatch` |
| 4.7.3 | 1 to 3 | `TestValidateTopicFilter`, `TestValidateTopicName` |
| 4.8.2 | 1, 2 | `TestValidateTopicFilter` |
| 4.9.0 | 1 to 3 | `TestSendOrder` |
| 4.12.0 | 3, 5 | `TestAuthentication`, `TestAuthenticationFails`, `TestReauthenticationFails` |
| 4.12.0 | 7 | `TestReauthenticateNeedsAnAuthenticator` |
| 4.12.1 | 1 | `TestAuthentication` |
| 4.12.1 | 2 | `TestReauthenticationFails` |
| 4.13.2 | 1 | `TestConnectRefusal`, `TestTransportDisconnectByTheBroker` |
| 6.0.0 | 1 | `TestWrite`, `TestReadText`, `TestDrain` |
| 6.0.0 | 2 | `TestRead` |
| 6.0.0 | 3 | `TestDialer`, `TestOpen` |

### MQTT 3.1.1 for a Client

| Section | Requirements | Tests |
| --- | --- | --- |
| 1.5.3 | 1, 2 | `TestValidateString` |
| 1.5.3 | 3 | `TestReadKeepsAByteOrderMark` |
| 2.2.2 | 1 | `TestReadRefusesTheHeader` |
| 2.2.2 | 2 | `TestTransportEnds` |
| 2.3.1 | 1 | `TestPublishRefusedOnWrite`, `TestSubscribeRefusedOnWrite`, `TestUnsubscribeRefusedOnWrite` |
| 2.3.1 | 2, 3 | `TestIdentifiers`, `TestExchange` |
| 2.3.1 | 5 | `TestPublish` |
| 2.3.1 | 6 | `TestPublishAtLeastOnce`, `TestPublishExactlyOnce`, `TestReceive` |
| 3.1.0 | 1 | `TestClientConnectAndDisconnect` |
| 3.1.2 | 4 | `TestResend`, `TestReceiveTwice`, `TestSessionGoesOn` |
| 3.1.2 | 6 | `TestSessionEndsWithTheConnection`, `TestConnectDiscardsAnUnknownSession` |
| 3.1.2 | 9, 11, 18 to 21 | `TestConnect`, `TestConnectRefusedOnRead` |
| 3.1.2 | 13 to 15, 22 | `TestConnectRefusedOnRead`, `TestConnectRefusedOnWrite` |
| 3.1.2 | 23 | `TestKeepAlive` |
| 3.1.3 | 1, 3 | `TestConnect`, `TestConnectRefusedOnRead` |
| 3.1.3 | 2 | `TestStoreKeepsTheSession`, `TestStoreRefused` |
| 3.1.3 | 4 | `TestConnectRefusedOnRead`, `TestConnectRefusedOnWrite` |
| 3.1.3 | 7 | `TestConnectRefusedOnWrite` |
| 3.1.3 | 10, 11 | `TestConnectRefusedOnWrite`, `TestValidateString` |
| 3.3.1 | 1 | `TestResend` |
| 3.3.1 | 2, 4 | `TestPublishRefusedOnRead`, `TestPublishRefusedOnWrite` |
| 3.3.1 | 3 | `TestSendOrder`, `TestResend` |
| 3.3.2 | 1 | `TestPublish`, `TestPublishRefusedOnRead`, `TestPublishRefusedOnWrite` |
| 3.3.2 | 2 | `TestPublishRefusedOnRead`, `TestPublishRefusedOnWrite` |
| 3.3.4 | 1 | `TestReceive`, `TestConsume` |
| 3.6.1 | 1 | `TestAck`, `TestReadRefusesTheHeader` |
| 3.8.1 | 1 | `TestSubscribe`, `TestReadRefusesTheHeader` |
| 3.8.3 | 1 | `TestSubscribeRefusedOnWrite`, `TestValidateTopicFilter` |
| 3.8.3 | 3 | `TestSubscribeRefusedOnRead`, `TestSubscribeRefusedOnWrite` |
| 3.10.1 | 1 | `TestUnsubscribe`, `TestReadRefusesTheHeader` |
| 3.10.3 | 1, 2 | `TestUnsubscribeRefusedOnRead`, `TestUnsubscribeRefusedOnWrite` |
| 3.14.4 | 1, 2 | `TestClientConnectAndDisconnect` |
| 4.1.0 | 1, 2 | `TestExchange` |
| 4.3.1 | 1 | `TestSendOrder` |
| 4.3.2 | 1 | `TestPublishAtLeastOnce`, `TestExchange` |
| 4.3.2 | 2 | `TestReceive`, `TestExchange` |
| 4.3.3 | 1 | `TestPublishExactlyOnce`, `TestResend` |
| 4.3.3 | 2 | `TestReceive`, `TestReceiveTwice`, `TestReceiveOnceBefore311` |
| 4.4.0 | 1 | `TestResend`, `TestExchange` |
| 4.5.0 | 2 | `TestConsumeWithoutAHandler` |
| 4.6.0 | 1, 4 | `TestResend`, `TestExchange` |
| 4.6.0 | 2, 3 | `TestReceiveOrder`, `TestExchange` |
| 4.7.1 | 1 | `TestValidateTopicName` |
| 4.7.1 | 2, 3 | `TestValidateTopicFilter`, `TestMatch` |
| 4.7.3 | 1 to 3 | `TestValidateTopicFilter`, `TestValidateTopicName` |
| 4.8.0 | 1 | `TestTransportEnds` |
| 4.8.0 | 2 | `TestStoreFailsForAnAnswer` |
| 6.0.0 | 1 | `TestWrite`, `TestReadText`, `TestDrain` |
| 6.0.0 | 2 | `TestRead` |
| 6.0.0 | 3 | `TestDialer`, `TestOpen` |
| 7.0.0 | 2 | `TestPublish` |
| 7.1.2 | 1 | `TestConnectOverTCP` |

## Requirements for Servers Only

### MQTT 5.0 for Servers

| Section | Requirements |
| --- | --- |
| 2.2.1 | 4, 6 |
| 3.1.0 | 2 |
| 3.1.2 | 2, 3, 5 to 8, 10, 14, 15, 22, 24 to 29 |
| 3.1.3 | 5 to 10 |
| 3.1.4 | 1 to 6 |
| 3.2.0 | 1, 2 |
| 3.2.2 | 1 to 3, 6 to 10, 12, 13, 16, 19, 20, 22 |
| 3.3.1 | 5 to 13 |
| 3.3.2 | 3 to 6, 11, 12, 15 to 18, 20 |
| 3.3.4 | 2 to 5, 9, 10 |
| 3.8.3 | 3, 5 |
| 3.8.4 | 1 to 8 |
| 3.9.2 | 1, 2 |
| 3.9.3 | 1, 2 |
| 3.10.4 | 1 to 6 |
| 3.11.2 | 1, 2 |
| 3.11.3 | 1, 2 |
| 3.12.4 | 1 |
| 3.14.0 | 1 |
| 3.14.2 | 2 |
| 3.14.4 | 3 |
| 4.1.0 | 2 |
| 4.5.0 | 1 |
| 4.6.0 | 5, 6 |
| 4.7.2 | 1 |
| 4.7.3 | 4 |
| 4.8.2 | 3 to 6 |
| 4.12.0 | 1, 2, 4, 6 |
| 4.13.1 | 1 |
| 6.0.0 | 4 |

### MQTT 3.1.1 for Servers

| Section | Requirements |
| --- | --- |
| 2.3.1 | 4, 7 |
| 3.1.0 | 2 |
| 3.1.2 | 1 to 3, 5, 7, 8, 10, 12, 16, 17, 24 |
| 3.1.3 | 5, 6, 8, 9 |
| 3.1.4 | 1 to 5 |
| 3.2.0 | 1 |
| 3.2.2 | 1 to 6 |
| 3.3.1 | 5 to 12 |
| 3.3.2 | 3 |
| 3.3.5 | 1, 2 |
| 3.8.3 | 2, 4 |
| 3.8.4 | 1 to 6 |
| 3.9.3 | 1, 2 |
| 3.10.4 | 1 to 6 |
| 3.12.4 | 1 |
| 3.14.1 | 1 |
| 3.14.4 | 3 |
| 4.5.0 | 1 |
| 4.6.0 | 5, 6 |
| 4.7.2 | 1 |
| 4.7.3 | 4 |
| 6.0.0 | 4 |
| 7.0.0 | 1 |
| 7.1.1 | 1 |
