<!-- markdownlint-disable MD024 -->
# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Chores

- **deps:** Update peter-evans/create-pull-request action to v8.1.7 by @renovate[bot] in [#89](https://github.com/nicholas-fedor/mqtt-client/pull/89)
- Update the copyright year to 2027 by @nicholas-fedor in [#87](https://github.com/nicholas-fedor/mqtt-client/pull/87)
- **deps:** Update peter-evans/create-pull-request action to v8.1.6 by @renovate[bot] in [#85](https://github.com/nicholas-fedor/mqtt-client/pull/85)

## [0.3.0] - 2026-12-31

### Added

- Add ErrRequestTooLarge for a request above the size limit by @nicholas-fedor in [#80](https://github.com/nicholas-fedor/mqtt-client/pull/80)
- **websocket:** Add CloseError with the close reason of the server by @nicholas-fedor in [#74](https://github.com/nicholas-fedor/mqtt-client/pull/74)
- Add IsTemporary for retry decisions by @nicholas-fedor in [#72](https://github.com/nicholas-fedor/mqtt-client/pull/72)

### Changed

- Publish without a copy of the payload by @nicholas-fedor in [#82](https://github.com/nicholas-fedor/mqtt-client/pull/82)
- **websocket:** Move the proxy code to an internal package by @nicholas-fedor in [#70](https://github.com/nicholas-fedor/mqtt-client/pull/70)
- **filestore:** Move the file format to an internal package by @nicholas-fedor in [#68](https://github.com/nicholas-fedor/mqtt-client/pull/68)
- Move the life of the client to internal/supervisor by @nicholas-fedor in [#66](https://github.com/nicholas-fedor/mqtt-client/pull/66)
- Move the opening of connections to internal/supervisor by @nicholas-fedor in [#64](https://github.com/nicholas-fedor/mqtt-client/pull/64)
- Move the queue of received messages to internal/inbox by @nicholas-fedor in [#62](https://github.com/nicholas-fedor/mqtt-client/pull/62)
- Move the connection code to internal/link by @nicholas-fedor in [#60](https://github.com/nicholas-fedor/mqtt-client/pull/60)
- Decouple the connection code from the client by @nicholas-fedor in [#58](https://github.com/nicholas-fedor/mqtt-client/pull/58)
- Move the shared session to internal/session by @nicholas-fedor in [#56](https://github.com/nicholas-fedor/mqtt-client/pull/56)
- Move turn and sequence to internal/order by @nicholas-fedor in [#52](https://github.com/nicholas-fedor/mqtt-client/pull/52)

### Chores

- **deps:** Update zizmorcore/zizmor-action action to v0.10.0 by @renovate[bot] in [#54](https://github.com/nicholas-fedor/mqtt-client/pull/54)
- **deps:** Update peter-evans/create-pull-request action to v8.1.5 by @renovate[bot] in [#50](https://github.com/nicholas-fedor/mqtt-client/pull/50)
- **deps:** Update nicholas-fedor/actionlint-action action to v1.0.21 by @renovate[bot] in [#48](https://github.com/nicholas-fedor/mqtt-client/pull/48)
- **deps:** Update nicholas-fedor/govulncheck-action action to v1.1.4 by @renovate[bot] in [#46](https://github.com/nicholas-fedor/mqtt-client/pull/46)
- **release:** Publish a GitHub release for each tag by @nicholas-fedor in [#44](https://github.com/nicholas-fedor/mqtt-client/pull/44)

### Fixed

- Report the reason of the broker after a failed write by @nicholas-fedor in [#78](https://github.com/nicholas-fedor/mqtt-client/pull/78)
- Find the client identifier of a damaged session on a clean start by @nicholas-fedor in [#76](https://github.com/nicholas-fedor/mqtt-client/pull/76)

## [0.2.0] - 2026-12-25

### Added

- **mqtttest:** Add a broker for the tests of programs that use MQTT by @nicholas-fedor in [#39](https://github.com/nicholas-fedor/mqtt-client/pull/39)

### Changed

- Make a blocking publish allocate less by @nicholas-fedor in [#17](https://github.com/nicholas-fedor/mqtt-client/pull/17)
- Make Connect free on a client that is connected by @nicholas-fedor in [#15](https://github.com/nicholas-fedor/mqtt-client/pull/15)

### Chores

- **deps:** Update emqx/emqx docker tag to v6.3.4 by @renovate[bot] in [#37](https://github.com/nicholas-fedor/mqtt-client/pull/37)

### Documentation

- Explain how to connect through a proxy by @nicholas-fedor in [#19](https://github.com/nicholas-fedor/mqtt-client/pull/19)

### Fixed

- **websocket:** Refuse a Host field that is not a host by @nicholas-fedor in [#41](https://github.com/nicholas-fedor/mqtt-client/pull/41)
- **websocket:** Accept Host and User-Agent fields in any spelling by @nicholas-fedor in [#35](https://github.com/nicholas-fedor/mqtt-client/pull/35)
- **websocket:** Keep the broker URL from redirect targets by @nicholas-fedor in [#33](https://github.com/nicholas-fedor/mqtt-client/pull/33)
- **websocket:** Keep the answer of a server out of errors by @nicholas-fedor in [#31](https://github.com/nicholas-fedor/mqtt-client/pull/31)
- **websocket:** Report a proxy that refuses the tunnel for wss by @nicholas-fedor in [#29](https://github.com/nicholas-fedor/mqtt-client/pull/29)
- Keep the reason of the broker when a write fails by @nicholas-fedor in [#27](https://github.com/nicholas-fedor/mqtt-client/pull/27)
- **websocket:** Tunnel through an HTTP proxy for ws by @nicholas-fedor in [#25](https://github.com/nicholas-fedor/mqtt-client/pull/25)
- **websocket:** Stop after a refused redirect by @nicholas-fedor in [#23](https://github.com/nicholas-fedor/mqtt-client/pull/23)
- **websocket:** Connect from a browser by @nicholas-fedor in [#21](https://github.com/nicholas-fedor/mqtt-client/pull/21)
- Name the likely mistake in the errors of Connect by @nicholas-fedor in [#13](https://github.com/nicholas-fedor/mqtt-client/pull/13)
- Keep the text of others in errors short and on one line by @nicholas-fedor in [#11](https://github.com/nicholas-fedor/mqtt-client/pull/11)

## [0.1.0] - 2026-12-23

### Added

- Connect over WebSocket by @nicholas-fedor
- Reconnect and keep sessions by @nicholas-fedor
- Subscribe and receive messages by @nicholas-fedor
- Publish messages by @nicholas-fedor
- Keep session state in memory and on disk by @nicholas-fedor
- Connect, authenticate, keep alive and disconnect by @nicholas-fedor
- **packet:** Read and write every packet of 5.0 and 3.1.1 by @nicholas-fedor

### Chores

- **renovate:** Skip major updates of indirect Go modules by @nicholas-fedor in [#8](https://github.com/nicholas-fedor/mqtt-client/pull/8)
- **deps:** Update module go.yaml.in/yaml/v3 to v3.0.6 by @renovate[bot] in [#1](https://github.com/nicholas-fedor/mqtt-client/pull/1)
- **deps:** Update codecov/codecov-action action to v7.2.0 by @renovate[bot] in [#2](https://github.com/nicholas-fedor/mqtt-client/pull/2)
- Prepare releases of both modules by @nicholas-fedor
- Keep the linter from respelling Mosquitto by @nicholas-fedor
- Remove unused lint directives by @nicholas-fedor
- Add project scaffold by @nicholas-fedor

### Documentation

- **agents:** Require pull requests for changes to main by @nicholas-fedor
- Describe the client in its package documentation by @nicholas-fedor
- Remove line breaks inside sentences by @nicholas-fedor

### Fixed

- Limit the messages under way on 3.1.1 by @nicholas-fedor
- Choose the client identifier before checking the configuration by @nicholas-fedor

### Tests

- Run the client against brokers in containers by @nicholas-fedor
- Check that the conformance page lists every requirement by @nicholas-fedor
- Add benchmarks for publishing and receiving by @nicholas-fedor

### New Contributors

- @github-actions[bot] made their first contribution in [#9](https://github.com/nicholas-fedor/mqtt-client/pull/9)
- @nicholas-fedor made their first contribution in [#8](https://github.com/nicholas-fedor/mqtt-client/pull/8)
- @renovate[bot] made their first contribution in [#1](https://github.com/nicholas-fedor/mqtt-client/pull/1)

## Compare Releases

- [unreleased](https://github.com/nicholas-fedor/mqtt-client/compare/v0.3.0...HEAD)
- [0.3.0](https://github.com/nicholas-fedor/mqtt-client/compare/v0.2.0...v0.3.0)
- [0.2.0](https://github.com/nicholas-fedor/mqtt-client/compare/v0.1.0...v0.2.0)

<!-- generated by git-cliff -->
