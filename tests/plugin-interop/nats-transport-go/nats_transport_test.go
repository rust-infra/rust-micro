package natstransportinterop

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"go-micro.dev/v5/transport"
	nats "go-micro.dev/v5/transport/nats"
)

func natsURL() string {
	if address := os.Getenv("MICRO_NATS_URL"); address != "" {
		return address
	}
	return "nats://127.0.0.1:4222"
}

func helperPath() string {
	if path := os.Getenv("RUST_PLUGIN_HELPER"); path != "" {
		return path
	}
	return "../helper/target/debug/plugin-interop"
}

type helperProcess struct {
	command *exec.Cmd
	scanner *bufio.Scanner
	stderr  *bytes.Buffer
}

func startHelper(t *testing.T, args ...string) *helperProcess {
	t.Helper()
	command := exec.Command(helperPath(), args...)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatalf("helper stdout: %v", err)
	}
	stderr := &bytes.Buffer{}
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	t.Cleanup(func() {
		if command.Process != nil {
			_ = command.Process.Kill()
		}
		_ = command.Wait()
	})
	return &helperProcess{command: command, scanner: bufio.NewScanner(stdout), stderr: stderr}
}

func (process *helperProcess) line(t *testing.T, prefix string) string {
	t.Helper()
	for process.scanner.Scan() {
		line := process.scanner.Text()
		if strings.HasPrefix(line, prefix) {
			return line
		}
	}
	t.Fatalf("helper ended before %q: %s", prefix, process.stderr.String())
	return ""
}

func runHelper(t *testing.T, args ...string) string {
	t.Helper()
	output, err := exec.Command(helperPath(), args...).CombinedOutput()
	if err != nil {
		t.Fatalf("helper %v: %v\n%s", args, err, output)
	}
	return string(output)
}

func TestGoTransportToRustServer(t *testing.T) {
	address := natsURL()
	process := startHelper(t, "nats-transport-echo", "--address", address, "--subject", ":0", "--count", "2")
	subject := strings.TrimPrefix(process.line(t, "SUBJECT:"), "SUBJECT:")
	process.line(t, "READY")

	client, err := nats.NewTransport(transport.Addrs(address), transport.Timeout(10*time.Second)).Dial(subject)
	if err != nil {
		t.Fatalf("Go NATS transport dial: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	for index, body := range []string{"first", "second"} {
		request := &transport.Message{
			Header: map[string]string{"X-Interop": fmt.Sprintf("go-%d", index)},
			Body:   []byte(body),
		}
		if err := client.Send(request); err != nil {
			t.Fatalf("Go send: %v", err)
		}
		var response transport.Message
		if err := client.Recv(&response); err != nil {
			t.Fatalf("Go receive: %v; Rust helper stderr: %s", err, process.stderr.String())
		}
		if string(response.Body) != "rust:"+body {
			t.Fatalf("unexpected Rust response body %q", response.Body)
		}
		if response.Header["X-Interop-Reply"] != fmt.Sprintf("go-%d", index) {
			t.Fatalf("unexpected Rust response header %#v", response.Header)
		}
	}
}

func TestRustTransportToGoServer(t *testing.T) {
	address := natsURL()
	subject := fmt.Sprintf("plugin.nats.transport.rust.%d", time.Now().UnixNano())
	listener, err := nats.NewTransport(transport.Addrs(address), transport.Timeout(10*time.Second)).Listen(subject)
	if err != nil {
		t.Fatalf("Go NATS transport listen: %v", err)
	}
	listenerClosed := false
	t.Cleanup(func() {
		if !listenerClosed {
			_ = listener.Close()
		}
	})

	requestReceived := make(chan *transport.Message, 1)
	responseSent := make(chan error, 1)
	acceptDone := make(chan error, 1)
	go func() {
		acceptDone <- listener.Accept(func(socket transport.Socket) {
			defer socket.Close()
			var request transport.Message
			if err := socket.Recv(&request); err != nil {
				requestReceived <- nil
				return
			}
			requestReceived <- &request
			response := &transport.Message{
				Header: map[string]string{"X-Interop-Reply": request.Header["X-Interop"]},
				Body:   []byte("go:" + string(request.Body)),
			}
			responseSent <- socket.Send(response)
		})
	}()

	output := runHelper(t,
		"nats-transport-client",
		"--address", address,
		"--subject", subject,
		"--body", "rust-request",
	)
	if !strings.Contains(output, "BODY:go:rust-request") || !strings.Contains(output, "HEADER:from-rust") {
		t.Fatalf("unexpected Rust client output: %s", output)
	}
	select {
	case request := <-requestReceived:
		if request == nil || string(request.Body) != "rust-request" || request.Header["X-Interop"] != "from-rust" {
			t.Fatalf("Go listener received unexpected request %#v", request)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Go listener did not receive Rust transport request")
	}
	_ = listener.Close()
	listenerClosed = true
	select {
	case err := <-responseSent:
		if err != nil {
			t.Fatalf("Go response send: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Go listener did not send its response")
	}
	select {
	case <-acceptDone:
	case <-time.After(time.Second):
		t.Fatal("Go listener accept loop did not stop")
	}
}
