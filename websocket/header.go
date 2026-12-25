// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"fmt"
	"maps"
	"net/http"
	"slices"

	"golang.org/x/net/http/httpguts"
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
	host, err := httpguts.PunycodeHostPort(respell(header).Get("Host"))
	if err != nil || !httpguts.ValidHostHeader(host) {
		return fmt.Errorf("%w: the value of Host is not a host", errHeader)
	}

	return nil
}

// respell gives the fields that the HTTP client or the module handles itself their usual spelling, because both look
// only for that one. A field that is spelled host would go out next to the Host field of the HTTP client.
//
// Parameters:
//   - header: the header. It stays as it is.
//
// Returns:
//   - [http.Header]: a copy. When such a field has more than one spelling, the first one that is not empty counts. The
//     usual one comes first, and the others follow in alphabetical order. The names of all other fields stay, because a
//     server can want a certain spelling.
func respell(header http.Header) http.Header {
	respelled := header.Clone()

	for _, name := range slices.Sorted(maps.Keys(header)) {
		switch usual := http.CanonicalHeaderKey(name); usual {
		case name:
			// The copy has the field already.
		case "Accept-Encoding", "Content-Length", "Host", "Proxy-Authorization", "Trailer", "Transfer-Encoding",
			"User-Agent":
			if respelled.Get(usual) == "" {
				respelled[usual] = respelled[name]
			}

			delete(respelled, name)
		default:
		}
	}

	return respelled
}
