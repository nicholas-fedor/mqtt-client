// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"bufio"
	"cmp"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// tunnel opens connections through an HTTP proxy.
type tunnel struct {
	// transport holds the settings of the application.
	transport *http.Transport
	// proxy is the URL of the proxy.
	proxy *url.URL
	// credentials is the Proxy-Authorization field of the request, or empty.
	credentials string
}

// answerTimeout is how long a proxy has to answer. The HTTP client gives it as long for a request with TLS.
const answerTimeout = time.Minute

// takeCredentials removes the password for a proxy from a header.
//
// Parameters:
//   - header: the header. It loses every Proxy-Authorization field, in capital and in small letters.
//
// Returns:
//   - string: the value of the field, or an empty string.
func takeCredentials(header http.Header) string {
	credentials := header.Get("Proxy-Authorization")

	for name, values := range header {
		if !strings.EqualFold(name, "Proxy-Authorization") {
			continue
		}

		if len(values) > 0 {
			credentials = cmp.Or(credentials, values[0])
		}

		delete(header, name)
	}

	return credentials
}

// header returns the fields for the proxy.
//
// Parameters:
//   - ctx: the context for the function of the application.
//   - target: the host and the port of the server.
//
// Returns:
//   - [http.Header]: those of the application. The password from the URL of the proxy comes before one in the fields
//     for the proxy, and that before one in the request.
//   - error: an error of the function, or nil.
func (t *tunnel) header(ctx context.Context, target string) (http.Header, error) {
	added := t.transport.ProxyConnectHeader

	if get := t.transport.GetProxyConnectHeader; get != nil {
		var err error

		added, err = get(ctx, t.proxy, target)
		if err != nil {
			return nil, err
		}
	}

	header := make(http.Header)
	maps.Copy(header, added)

	credentials := cmp.Or(takeCredentials(header), t.credentials)

	if user := t.proxy.User; user != nil {
		password, _ := user.Password()

		credentials = "Basic " + base64.StdEncoding.EncodeToString([]byte(user.Username()+":"+password))
	}

	if credentials != "" {
		header.Set("Proxy-Authorization", credentials)
	}

	return header, nil
}

// open opens a tunnel.
//
// Parameters:
//   - ctx: bounds the opening. The connection outlives it. The proxy gets at most a minute to answer.
//   - target: the host and the port of the server.
//
// Returns:
//   - [net.Conn]: the connection to the server.
//   - error: a [*StatusError], an error of the connection to the proxy or one of the application's functions, or nil.
func (t *tunnel) open(ctx context.Context, _, target string) (net.Conn, error) {
	conn, err := t.connect(ctx)
	if err != nil {
		return nil, fmt.Errorf("connecting to the proxy: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, answerTimeout)
	defer cancel()

	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	err = t.request(ctx, conn, target)
	if err != nil {
		_ = conn.Close()

		ended := ctx.Err()
		if ended != nil {
			// The error only says that the connection is closed.
			return nil, fmt.Errorf("asking the proxy for a tunnel: %w", ended)
		}

		return nil, err
	}

	return conn, nil
}

// request asks the proxy to connect to a server.
//
// Parameters:
//   - ctx: the context for the functions of the application.
//   - conn: the connection to the proxy.
//   - target: the host and the port of the server.
//
// Returns:
//   - error: a [*StatusError], an error of the connection or one of the application's functions, or nil.
func (t *tunnel) request(ctx context.Context, conn net.Conn, target string) error {
	header, err := t.header(ctx, target)
	if err != nil {
		return err
	}

	//nolint:exhaustruct_v5 // The rest of a request is for servers.
	request := &http.Request{Method: http.MethodConnect, URL: &url.URL{Opaque: target}, Host: target, Header: header}

	err = request.Write(conn)
	if err != nil {
		return fmt.Errorf("asking the proxy for a tunnel: %w", err)
	}

	// The buffer takes nothing of the server, which does not speak before the client does.
	limit := cmp.Or(t.transport.MaxResponseHeaderBytes, http.DefaultMaxHeaderBytes)
	buffer := bufio.NewReader(io.LimitReader(conn, limit))

	var response *http.Response

	// HTTP allows interim answers before the final one.
	for response == nil || response.StatusCode < http.StatusOK {
		response, err = http.ReadResponse(buffer, request) //nolint:bodyclose // The connection is the body.
		if err != nil {
			return fmt.Errorf("asking the proxy for a tunnel: %w", conceal(ctx, err))
		}
	}

	if check := t.transport.OnProxyConnectResponse; check != nil {
		err = check(ctx, t.proxy, request, response)
		if err != nil {
			return err
		}
	}

	if response.StatusCode >= http.StatusMultipleChoices {
		return &StatusError{Code: response.StatusCode, proxy: true}
	}

	return nil
}
