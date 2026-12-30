// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"fmt"
	"net/http"

	"golang.org/x/net/http/httpguts"

	"github.com/nicholas-fedor/mqtt-client/websocket/internal/proxy"
)

// checkHost checks the Host field.
//
// The HTTP client would send an empty one instead of a value that is not a host.
//
// Parameters:
//   - header: the header, with the field in any spelling or without it.
//
// Returns:
//   - error: an error without the value, or nil.
func checkHost(header http.Header) error {
	ascii, err := httpguts.PunycodeHostPort(host(header))
	if err != nil || !httpguts.ValidHostHeader(ascii) {
		return fmt.Errorf("%w: the value of Host is not a host", errHeader)
	}

	return nil
}

// host returns the value of the Host field.
//
// Parameters:
//   - header: the header, with the field in any spelling or without it.
//
// Returns:
//   - string: the value, or empty for the host of the URL.
func host(header http.Header) string {
	return proxy.Respell(header).Get("Host")
}
