// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package interop tests the client against real brokers.
//
// The brokers run in containers, which compose.yaml describes. The tests need the command that runs Compose files in
// the variable MQTT_CLIENT_COMPOSE, such as "docker compose". Without it they are skipped.
//
// It is a module of its own because it needs the client and the WebSocket module, and neither of them imports the
// other.
package interop
