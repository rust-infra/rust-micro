// Package h2transport lets the official go-micro client exercise the
// transport.Transport contract over cleartext HTTP/2.
package h2transport

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"

	"go-micro.dev/v5/logger"
	"go-micro.dev/v5/transport"
	"golang.org/x/net/http2"
)

const (
	frameData  = byte(0)
	frameError = byte(1)
	frameEOS   = byte(2)
)

// Transport is an H2C transport backed by net/http's HTTP/2 client.
type Transport struct {
	httpClient *http.Client
	fallback   transport.Transport
}

// New creates an H2C transport.
func New() *Transport {
	dialer := &net.Dialer{}
	h2 := &http2.Transport{
		AllowHTTP: true,
		DialTLSContext: func(ctx context.Context, network, address string, _ *tls.Config) (net.Conn, error) {
			return dialer.DialContext(ctx, network, address)
		},
	}
	return &Transport{
		httpClient: &http.Client{Transport: h2},
		fallback:   transport.NewHTTPTransport(),
	}
}

// Init implements transport.Transport.
func (t *Transport) Init(...transport.Option) error { return nil }

// Options implements transport.Transport.
func (t *Transport) Options() transport.Options {
	return transport.Options{Logger: logger.DefaultLogger}
}

// Dial implements transport.Transport.
func (t *Transport) Dial(address string, _ ...transport.DialOption) (transport.Client, error) {
	return &Socket{
		client:  t.httpClient,
		address: address,
		results: make(chan responseResult, 1),
	}, nil
}

// Listen delegates to the standard HTTP transport, whose server supports H2C.
func (t *Transport) Listen(address string, opts ...transport.ListenOption) (transport.Listener, error) {
	return t.fallback.Listen(address, opts...)
}

// String implements transport.Transport.
func (t *Transport) String() string { return "h2c" }

type responseResult struct {
	headers map[string]string
	body    io.ReadCloser
	err     error
}

// Socket is one HTTP/2 request stream.
type Socket struct {
	client  *http.Client
	address string
	results chan responseResult

	mu       sync.Mutex
	started  bool
	closed   bool
	reader   *messageReader
	response io.ReadCloser
	body     *bufio.Reader
	headers  map[string]string
}

// Recv implements transport.Client.
func (s *Socket) Recv(message *transport.Message) error {
	if message == nil {
		return errors.New("message is nil")
	}
	response, headers := s.responseReader()
	if response == nil {
		result := <-s.results
		if result.err != nil {
			return result.err
		}
		s.mu.Lock()
		s.response = result.body
		s.headers = result.headers
		response = result.body
		headers = result.headers
		s.mu.Unlock()
	}

	s.mu.Lock()
	if s.body == nil {
		s.body = bufio.NewReader(response)
	}
	reader := s.body
	s.mu.Unlock()
	header := make([]byte, 5)
	if _, err := io.ReadFull(reader, header); err != nil {
		if errors.Is(err, io.EOF) {
			return io.EOF
		}
		return err
	}
	length := binary.BigEndian.Uint32(header[:4])
	kind := header[4]
	payload := make([]byte, length)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return err
	}

	if message.Header == nil {
		message.Header = make(map[string]string, len(headers))
	}
	for key, value := range headers {
		message.Header[key] = value
	}
	switch kind {
	case frameEOS:
		return io.EOF
	case frameError:
		message.Header["Micro-Error"] = string(payload)
		message.Body = nil
	case frameData:
		message.Body = payload
	default:
		return errors.New("unknown h2 frame kind")
	}
	return nil
}

func (s *Socket) responseReader() (io.ReadCloser, map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.response, s.headers
}

// Send implements transport.Client.
func (s *Socket) Send(message *transport.Message) error {
	if message == nil {
		return errors.New("message is nil")
	}
	frame := encodeFrame(message)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return io.EOF
	}
	if !s.started {
		s.started = true
		s.reader = newMessageReader()
		request, err := http.NewRequest(http.MethodPost, "http://"+s.address+"/", s.reader)
		if err != nil {
			s.mu.Unlock()
			return err
		}
		request.ContentLength = -1
		request.Header.Set("Micro-H2-Framing", "length")
		for key, value := range message.Header {
			request.Header.Set(key, value)
		}
		go func() {
			response, err := s.client.Do(request)
			if err != nil {
				s.results <- responseResult{err: err}
				return
			}
			headers := make(map[string]string, len(response.Header))
			for key, values := range response.Header {
				if len(values) > 0 {
					headers[key] = values[0]
				}
			}
			s.results <- responseResult{headers: headers, body: response.Body}
		}()
	}
	reader := s.reader
	s.mu.Unlock()
	return reader.push(frame)
}

func encodeFrame(message *transport.Message) []byte {
	kind := frameData
	payload := message.Body
	if raw := message.Header["Micro-Error"]; raw != "" {
		if raw == "EOS" {
			kind = frameEOS
			payload = nil
		} else {
			kind = frameError
			payload = []byte(raw)
		}
	}
	frame := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	frame[4] = kind
	copy(frame[5:], payload)
	return frame
}

// Close implements transport.Client.
func (s *Socket) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	reader := s.reader
	response := s.response
	s.mu.Unlock()

	if reader != nil {
		reader.close()
	}
	if response != nil {
		return response.Close()
	}
	return nil
}

// Local implements transport.Client.
func (s *Socket) Local() string { return "h2c" }

// Remote implements transport.Client.
func (s *Socket) Remote() string { return s.address }

type messageReader struct {
	mu     sync.Mutex
	cond   *sync.Cond
	queue  [][]byte
	closed bool
}

func newMessageReader() *messageReader {
	reader := &messageReader{}
	reader.cond = sync.NewCond(&reader.mu)
	return reader
}

func (r *messageReader) push(frame []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return io.EOF
	}
	r.queue = append(r.queue, frame)
	r.cond.Signal()
	return nil
}

func (r *messageReader) close() {
	r.mu.Lock()
	r.closed = true
	r.cond.Broadcast()
	r.mu.Unlock()
}

func (r *messageReader) Read(buffer []byte) (int, error) {
	r.mu.Lock()
	for len(r.queue) == 0 && !r.closed {
		r.cond.Wait()
	}
	if len(r.queue) == 0 {
		r.mu.Unlock()
		return 0, io.EOF
	}
	read := copy(buffer, r.queue[0])
	if read == len(r.queue[0]) {
		r.queue = r.queue[1:]
	} else {
		r.queue[0] = r.queue[0][read:]
	}
	r.mu.Unlock()
	return read, nil
}

func (r *messageReader) Close() error {
	r.close()
	return nil
}
