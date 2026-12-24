// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"bufio"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	"golang.org/x/net/idna"
)

// tunnel opens connections through an HTTP proxy.
type tunnel struct {
	// transport holds the settings of the application.
	transport *http.Transport
	// proxy is the URL of the proxy.
	proxy *url.URL
	// host is the name of the proxy in ASCII, or its IP address.
	host string
	// credentials is the Proxy-Authorization field of the request, or empty.
	credentials string
}

// dialer opens a network connection.
type dialer = func(ctx context.Context, network, address string) (net.Conn, error)

// answerTimeout is how long a proxy has to answer. The HTTP client gives it as long for a request with TLS.
const answerTimeout = time.Minute

// hostname returns the host of a URL as a name server knows it.
//
// Parameters:
//   - address: the URL.
//
// Returns:
//   - string: the host. A name with other characters than ASCII is converted, unless it is not valid.
func hostname(address *url.URL) string {
	host := address.Hostname()

	if strings.ContainsFunc(host, func(char rune) bool { return char > unicode.MaxASCII }) {
		ascii, err := idna.Lookup.ToASCII(host)
		if err == nil {
			return ascii
		}
	}

	return host
}

// prefer returns the function of a transport that dials.
//
// Parameters:
//   - dial: the function that takes a context, or nil.
//   - old: the older one, or nil.
//
// Returns:
//   - dialer: the first one that is not nil, or nil.
func prefer(dial dialer, old func(network, address string) (net.Conn, error)) dialer {
	if dial != nil || old == nil {
		return dial
	}

	return func(_ context.Context, network, address string) (net.Conn, error) { return old(network, address) }
}

// route returns the transport for a request, and the request to give it.
//
// The HTTP client would hand a request without TLS to an HTTP proxy, which often drops the fields for WebSocket. Such a
// request goes through a tunnel instead.
//
// Parameters:
//   - transport: the transport of the application.
//   - request: the request. The end of its context also ends the opening of a tunnel.
//
// Returns:
//   - [http.RoundTripper]: a transport for this request only. It is that of the application when the request uses TLS,
//     and when the application has no Proxy function or not an [*http.Transport].
//   - [*http.Request]: the request. For a tunnel it has no Proxy-Authorization field, which only the proxy gets.
//   - error: the error of the Proxy function of the application, or nil.
func route(transport http.RoundTripper, request *http.Request) (http.RoundTripper, *http.Request, error) {
	settings, ok := transport.(*http.Transport)
	if !ok || settings.Proxy == nil || request.URL.Scheme != "http" {
		return transport, request, nil
	}

	proxy, err := settings.Proxy(request)
	if err != nil {
		return nil, nil, fmt.Errorf("choosing the proxy: %w", err)
	}

	once := settings.Clone()

	// The function could choose another proxy if the transport asked it again.
	once.Proxy = http.ProxyURL(proxy)
	// Nobody uses the transport again, so it must not keep the connection of a redirect.
	once.DisableKeepAlives = true

	if proxy == nil || proxy.Scheme == "socks5" || proxy.Scheme == "socks5h" {
		return once, request, nil
	}

	opener := &tunnel{
		transport: settings, proxy: proxy, host: hostname(proxy),
		credentials: request.Header.Get("Proxy-Authorization"),
	}
	inner := request.Clone(request.Context())
	inner.Header.Del("Proxy-Authorization")

	once.Proxy = nil
	// The request for WebSocket exists only in HTTP/1.1.
	once.Protocols = new(http.Protocols)
	once.Protocols.SetHTTP1(true)

	once.DialContext = func(_ context.Context, _, target string) (net.Conn, error) {
		return opener.open(request.Context(), target) //nolint:contextcheck // The other one outlives the request.
	}

	return once, inner, nil
}

// connect connects to the proxy.
//
// Parameters:
//   - ctx: bounds the attempt. The connection outlives it.
//
// Returns:
//   - [net.Conn]: the connection. It uses TLS if the URL of the proxy has the scheme https.
//   - error: an error of the dial function or of TLS, or nil.
func (t *tunnel) connect(ctx context.Context) (net.Conn, error) {
	secure, port := t.proxy.Scheme == "https", "80"
	if secure {
		port = "443"
	}

	address := net.JoinHostPort(t.host, cmp.Or(t.proxy.Port(), port))

	//nolint:staticcheck // Applications can still set the older function.
	if dial := prefer(t.transport.DialTLSContext, t.transport.DialTLS); secure && dial != nil {
		return dial(ctx, "tcp", address)
	}

	dial := prefer(t.transport.DialContext, t.transport.Dial) //nolint:staticcheck // The same.
	if dial == nil {
		dial = new(net.Dialer).DialContext
	}

	conn, err := dial(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}

	if !secure {
		return conn, nil
	}

	return t.handshake(ctx, conn)
}

// handshake starts TLS with the proxy.
//
// Parameters:
//   - ctx: bounds the handshake.
//   - conn: the connection to the proxy. It closes when the handshake fails.
//
// Returns:
//   - [net.Conn]: the connection with TLS.
//   - error: the reason why there is none, or nil.
func (t *tunnel) handshake(ctx context.Context, conn net.Conn) (net.Conn, error) {
	settings := cmp.Or(t.transport.TLSClientConfig, new(tls.Config)).Clone()

	settings.ServerName = cmp.Or(settings.ServerName, t.host)
	settings.NextProtos = nil

	if limit := t.transport.TLSHandshakeTimeout; limit > 0 {
		var stop context.CancelFunc

		ctx, stop = context.WithTimeout(ctx, limit)
		defer stop()
	}

	secured := tls.Client(conn, settings)

	err := secured.HandshakeContext(ctx)
	if err != nil {
		_ = conn.Close()

		return nil, fmt.Errorf("TLS handshake: %w", err)
	}

	return secured, nil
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

	if t.credentials != "" && header.Get("Proxy-Authorization") == "" {
		header.Set("Proxy-Authorization", t.credentials)
	}

	if user := t.proxy.User; user != nil {
		password, _ := user.Password()
		credentials := base64.StdEncoding.EncodeToString([]byte(user.Username() + ":" + password))
		header.Set("Proxy-Authorization", "Basic "+credentials)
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
func (t *tunnel) open(ctx context.Context, target string) (net.Conn, error) {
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
			return fmt.Errorf("asking the proxy for a tunnel: %w", err)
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
