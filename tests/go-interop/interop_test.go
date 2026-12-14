package interop

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	jwttoken "github.com/micro/plugins/v5/auth/jwt/token"
	"github.com/miekg/dns"
	micro "go-micro.dev/v5"
	goauth "go-micro.dev/v5/auth"
	"go-micro.dev/v5/broker"
	"go-micro.dev/v5/client"
	debughandler "go-micro.dev/v5/debug/handler"
	debugproto "go-micro.dev/v5/debug/proto"
	merrors "go-micro.dev/v5/errors"
	"go-micro.dev/v5/metadata"
	"go-micro.dev/v5/registry"
	"go-micro.dev/v5/server"
	"go-micro.dev/v5/transport"
	grpctransport "go-micro.dev/v5/transport/grpc"
	"golang.org/x/net/ipv4"

	"gointerop/h2transport"
)

const (
	jsonContentType  = "application/json"
	protoContentType = "application/protobuf"
	waitTimeout      = 20 * time.Second
)

var (
	rustBinary string
	mdnsIP     string
	mdnsIface  *net.Interface
	nameSeq    uint64
)

func TestMain(m *testing.M) {
	root, err := filepath.Abs("../..")
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolve workspace: %v\n", err)
		os.Exit(1)
	}
	peerManifest := filepath.Join(root, "tests", "go-interop", "peer", "Cargo.toml")
	build := exec.Command("cargo", "build", "--manifest-path", peerManifest)
	build.Stdout = os.Stderr
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		fmt.Fprintf(os.Stderr, "build Rust interop peer: %v\n", err)
		os.Exit(1)
	}
	targetDir := os.Getenv("CARGO_TARGET_DIR")
	if targetDir == "" {
		targetDir = filepath.Join(root, "tests", "go-interop", "peer", "target")
	}
	rustBinary = filepath.Join(targetDir, "debug", "interop")
	interfaceName := os.Getenv("INTEROP_MDNS_INTERFACE")
	if interfaceName == "" {
		interfaceName, err = defaultMulticastInterface()
		if err != nil {
			fmt.Fprintf(os.Stderr, "interop requires an active multicast IPv4 interface: %v\n", err)
			os.Exit(1)
		}
	}
	mdnsIP, err = interfaceIPv4(interfaceName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "interop requires an active multicast IPv4 interface: %v\n", err)
		os.Exit(1)
	}
	if err := verifyMulticast(interfaceName); err != nil {
		fmt.Fprintf(os.Stderr, "interop interface check failed: %v\n", err)
		os.Exit(1)
	}
	mdnsIface, err = net.InterfaceByName(interfaceName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolve mDNS interface: %v\n", err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}

func TestJWTInterop(t *testing.T) {
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate RSA key: %v", err)
	}
	privatePEM := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(privateKey),
	})
	publicDER, err := x509.MarshalPKIXPublicKey(&privateKey.PublicKey)
	if err != nil {
		t.Fatalf("marshal RSA public key: %v", err)
	}
	publicPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicDER})
	privateB64 := base64.StdEncoding.EncodeToString(privatePEM)
	publicB64 := base64.StdEncoding.EncodeToString(publicPEM)

	provider := jwttoken.New(
		jwttoken.WithPrivateKey(privateB64),
		jwttoken.WithPublicKey(publicB64),
	)
	goToken, err := provider.Generate(&goauth.Account{
		ID:       "go-alice",
		Type:     "service",
		Issuer:   "go.micro.auth",
		Scopes:   []string{"admin"},
		Metadata: map[string]string{"team": "platform"},
	}, jwttoken.WithExpiry(time.Hour))
	if err != nil {
		t.Fatalf("generate Go JWT: %v", err)
	}

	jwtBinary := filepath.Join(filepath.Dir(rustBinary), "jwt")
	baseEnv := append(os.Environ(),
		"JWT_PRIVATE_KEY="+privateB64,
		"JWT_PUBLIC_KEY="+publicB64,
	)
	run := func(mode string, extra ...string) string {
		cmd := exec.Command(jwtBinary, mode)
		cmd.Env = append(append([]string{}, baseEnv...), extra...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("rust JWT %s: %v\n%s", mode, err, out)
		}
		return strings.TrimSpace(string(out))
	}

	var verified struct {
		ID       string            `json:"id"`
		Kind     string            `json:"kind"`
		Issuer   string            `json:"issuer"`
		Scopes   []string          `json:"scopes"`
		Metadata map[string]string `json:"metadata"`
	}
	if err := json.Unmarshal(
		[]byte(run("verify", "JWT_TOKEN="+goToken.Token)),
		&verified,
	); err != nil {
		t.Fatalf("decode Rust JWT account: %v", err)
	}
	if verified.ID != "go-alice" || verified.Kind != "service" ||
		verified.Issuer != "go.micro.auth" || len(verified.Scopes) != 1 ||
		verified.Scopes[0] != "admin" || verified.Metadata["team"] != "platform" {
		t.Fatalf("Rust verified Go JWT as %+v", verified)
	}

	rustAccount, err := provider.Inspect(run("generate"))
	if err != nil {
		t.Fatalf("Go inspect Rust JWT: %v", err)
	}
	if rustAccount.ID != "rust-alice" || rustAccount.Type != "service" ||
		rustAccount.Issuer != "go.micro.auth" || len(rustAccount.Scopes) != 1 ||
		rustAccount.Scopes[0] != "admin" || rustAccount.Metadata["team"] != "platform" {
		t.Fatalf("Go inspected Rust JWT as %+v", rustAccount)
	}
}

func defaultMulticastInterface() (string, error) {
	interfaces, err := net.Interfaces()
	if err != nil {
		return "", err
	}
	for _, iface := range interfaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagMulticast == 0 {
			continue
		}
		if _, err := interfaceIPv4(iface.Name); err == nil {
			return iface.Name, nil
		}
	}
	return "", fmt.Errorf("no active multicast interface has a non-loopback IPv4 address")
}

func interfaceIPv4(name string) (string, error) {
	iface, err := net.InterfaceByName(name)
	if err != nil {
		return "", err
	}
	addresses, err := iface.Addrs()
	if err != nil {
		return "", err
	}
	for _, address := range addresses {
		ip, _, err := net.ParseCIDR(address.String())
		if err == nil && ip.To4() != nil && !ip.IsLoopback() {
			return ip.String(), nil
		}
	}
	return "", fmt.Errorf("%s has no non-loopback IPv4 address", name)
}

func verifyMulticast(name string) error {
	iface, err := net.InterfaceByName(name)
	if err != nil {
		return err
	}
	if iface.Flags&net.FlagUp == 0 {
		return fmt.Errorf("%s is down", name)
	}
	if iface.Flags&net.FlagMulticast == 0 {
		return fmt.Errorf("%s does not support multicast", name)
	}
	return nil
}

func uniqueName(prefix string) string {
	nameSeq++
	return fmt.Sprintf("%s-%x-%x", prefix, time.Now().UnixNano()&0xfffff, nameSeq)
}

type interfaceRegistry struct {
	iface   *net.Interface
	domain  string
	mu      sync.Mutex
	options registry.Options
	records map[string]*registry.Service
	started bool
}

type mdnsTXT struct {
	Metadata  map[string]string    `json:"metadata"`
	Service   string               `json:"service"`
	Version   string               `json:"version"`
	Endpoints []*registry.Endpoint `json:"endpoints"`
}

func (r *interfaceRegistry) Init(opts ...registry.Option) error {
	for _, option := range opts {
		option(&r.options)
	}
	return nil
}

func (r *interfaceRegistry) Options() registry.Options { return r.options }

func (r *interfaceRegistry) Register(service *registry.Service, _ ...registry.RegisterOption) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := service.Name + "/" + service.Version
	if existing := r.records[key]; existing != nil {
		for _, node := range service.Nodes {
			found := false
			for _, known := range existing.Nodes {
				if known.Id == node.Id {
					found = true
					break
				}
			}
			if !found {
				existing.Nodes = append(existing.Nodes, node)
			}
		}
	} else {
		copyRecord := *service
		r.records[key] = &copyRecord
	}
	if !r.started {
		if err := r.startResponder(); err != nil {
			return err
		}
		r.started = true
	}
	return nil
}

func (r *interfaceRegistry) Deregister(service *registry.Service, _ ...registry.DeregisterOption) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, node := range service.Nodes {
		key := service.Name + "/" + service.Version
		if record := r.records[key]; record != nil {
			filtered := record.Nodes[:0]
			for _, known := range record.Nodes {
				if known.Id != node.Id {
					filtered = append(filtered, known)
				}
			}
			record.Nodes = filtered
		}
	}
	return nil
}

func (r *interfaceRegistry) ListServices(_ ...registry.ListOption) ([]*registry.Service, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	services := make([]*registry.Service, 0, len(r.records))
	for _, service := range r.records {
		if len(service.Nodes) > 0 {
			services = append(services, service)
		}
	}
	return services, nil
}

func (r *interfaceRegistry) Watch(_ ...registry.WatchOption) (registry.Watcher, error) {
	return &interfaceWatcher{closed: make(chan struct{})}, nil
}

func (r *interfaceRegistry) String() string { return "mdns-" + r.iface.Name }

type interfaceWatcher struct {
	closed chan struct{}
}

func (w *interfaceWatcher) Next() (*registry.Result, error) {
	<-w.closed
	return nil, registry.ErrWatcherStopped
}

func (w *interfaceWatcher) Stop() {
	select {
	case <-w.closed:
	default:
		close(w.closed)
	}
}

func encodeMDNSTXT(txt mdnsTXT) ([]string, error) {
	value, err := json.Marshal(txt)
	if err != nil {
		return nil, err
	}
	var compressed bytes.Buffer
	writer := zlib.NewWriter(&compressed)
	if _, err := writer.Write(value); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	encoded := hex.EncodeToString(compressed.Bytes())
	fields := make([]string, 0, (len(encoded)+254)/255)
	for len(encoded) > 0 {
		size := 255
		if len(encoded) < size {
			size = len(encoded)
		}
		fields = append(fields, encoded[:size])
		encoded = encoded[size:]
	}
	return fields, nil
}

func (r *interfaceRegistry) startResponder() error {
	group := &net.UDPAddr{IP: net.ParseIP("224.0.0.251"), Port: 5353}
	connection, err := net.ListenMulticastUDP("udp4", r.iface, group)
	if err != nil {
		return err
	}
	_ = connection.SetReadBuffer(65536)
	go func() {
		buffer := make([]byte, 65536)
		for {
			read, source, err := connection.ReadFromUDP(buffer)
			if err != nil {
				return
			}
			query := new(dns.Msg)
			if query.Unpack(buffer[:read]) != nil || query.Response {
				continue
			}
			response := r.responseFor(query)
			if response == nil {
				continue
			}
			wire, err := response.Pack()
			if err == nil {
				_, _ = connection.WriteToUDP(wire, source)
				_, _ = connection.WriteToUDP(wire, group)
			}
		}
	}()
	return nil
}

func (r *interfaceRegistry) responseFor(query *dns.Msg) *dns.Msg {
	r.mu.Lock()
	defer r.mu.Unlock()
	var answers []dns.RR
	for _, question := range query.Question {
		for _, service := range r.records {
			serviceType := service.Name + "." + r.domain + "."
			if question.Qtype != dns.TypePTR || strings.TrimSuffix(question.Name, ".") != strings.TrimSuffix(serviceType, ".") {
				continue
			}
			for _, node := range service.Nodes {
				host, portText, err := net.SplitHostPort(node.Address)
				if err != nil {
					continue
				}
				port, err := strconv.Atoi(portText)
				if err != nil {
					continue
				}
				fields, err := encodeMDNSTXT(mdnsTXT{
					Metadata:  node.Metadata,
					Service:   service.Name,
					Version:   service.Version,
					Endpoints: service.Endpoints,
				})
				if err != nil {
					continue
				}
				instance := node.Id + "." + serviceType
				hostName := "go-micro.local."
				header := func(name string, recordType uint16) dns.RR_Header {
					return dns.RR_Header{Name: name, Rrtype: recordType, Class: dns.ClassINET, Ttl: 120}
				}
				answers = append(answers,
					&dns.PTR{Hdr: header(serviceType, dns.TypePTR), Ptr: instance},
					&dns.SRV{
						Hdr:      header(instance, dns.TypeSRV),
						Priority: 0,
						Weight:   0,
						Port:     uint16(port),
						Target:   hostName,
					},
					&dns.TXT{Hdr: header(instance, dns.TypeTXT), Txt: fields},
					&dns.A{Hdr: header(hostName, dns.TypeA), A: net.ParseIP(host)},
				)
			}
		}
	}
	if len(answers) == 0 {
		return nil
	}
	response := new(dns.Msg)
	response.SetReply(query)
	response.Authoritative = true
	response.RecursionAvailable = false
	response.Answer = answers
	return response
}

func (r *interfaceRegistry) GetService(name string, _ ...registry.GetOption) ([]*registry.Service, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
	defer cancel()
	connection, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP(mdnsIP)})
	if err != nil {
		return nil, err
	}
	defer connection.Close()
	ipv4Connection := ipv4.NewPacketConn(connection)
	group := &net.UDPAddr{IP: net.ParseIP("224.0.0.251"), Port: 5353}
	if err := ipv4Connection.SetMulticastInterface(r.iface); err != nil {
		return nil, err
	}
	if err := ipv4Connection.SetMulticastLoopback(true); err != nil {
		return nil, err
	}
	query := new(dns.Msg)
	serviceType := strings.TrimSuffix(name, ".") + "." + r.domain
	query.SetQuestion(serviceType+".", dns.TypePTR)
	query.RecursionDesired = false
	query.Question[0].Qclass |= 1 << 15
	wire, err := query.Pack()
	if err != nil {
		return nil, err
	}
	if _, err := connection.WriteToUDP(wire, group); err != nil {
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	_ = connection.SetReadDeadline(deadline)

	serviceMap := map[string]*registry.Service{}
	records := map[string]map[string]any{}
	packets := 0
	parseFailures := 0
	for {
		buffer := make([]byte, 65536)
		read, source, err := connection.ReadFromUDP(buffer)
		if err != nil {
			if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
				break
			}
			return nil, err
		}
		packets++
		message := new(dns.Msg)
		if err := message.Unpack(buffer[:read]); err != nil {
			parseFailures++
			continue
		}
		for _, record := range append(message.Answer, message.Extra...) {
			entry := records[record.Header().Name]
			if entry == nil {
				entry = map[string]any{}
				records[record.Header().Name] = entry
			}
			switch value := record.(type) {
			case *dns.SRV:
				entry["srv"] = value
			case *dns.TXT:
				entry["txt"] = value
			case *dns.A:
				entry["addr"] = value.A
			}
		}
		for instance, entry := range records {
			serviceRecord, ok := entry["srv"].(*dns.SRV)
			if !ok {
				continue
			}
			txtRecord, ok := entry["txt"].(*dns.TXT)
			if !ok {
				continue
			}
			txt, err := decodeMDNSTXT(txtRecord.Txt)
			if err != nil || txt.Service != name || serviceRecord.Hdr.Ttl == 0 {
				continue
			}
			addressIP, _ := entry["addr"].(net.IP)
			if addressIP == nil {
				addressIP, _ = records[serviceRecord.Target]["addr"].(net.IP)
			}
			if addressIP == nil {
				addressIP = source.IP
			}
			service := serviceMap[txt.Version]
			if service == nil {
				service = &registry.Service{
					Name:      txt.Service,
					Version:   txt.Version,
					Endpoints: txt.Endpoints,
				}
				serviceMap[txt.Version] = service
			}
			nodeID := strings.TrimSuffix(instance, "."+serviceType+".")
			found := false
			for _, node := range service.Nodes {
				if node.Id == nodeID {
					found = true
					break
				}
			}
			if !found {
				service.Nodes = append(service.Nodes, &registry.Node{
					Id:       nodeID,
					Address:  net.JoinHostPort(addressIP.String(), fmt.Sprint(serviceRecord.Port)),
					Metadata: txt.Metadata,
				})
			}
		}
	}
	r.mu.Lock()
	for _, local := range r.records {
		if local.Name != name {
			continue
		}
		target := serviceMap[local.Version]
		if target == nil {
			copyRecord := *local
			copyRecord.Nodes = append([]*registry.Node(nil), local.Nodes...)
			serviceMap[local.Version] = &copyRecord
			continue
		}
		for _, node := range local.Nodes {
			found := false
			for _, known := range target.Nodes {
				if known.Id == node.Id {
					found = true
					break
				}
			}
			if !found {
				target.Nodes = append(target.Nodes, node)
			}
		}
	}
	r.mu.Unlock()
	if len(serviceMap) == 0 {
		return nil, fmt.Errorf("%w (packets=%d parse_failures=%d records=%d)", registry.ErrNotFound, packets, parseFailures, len(records))
	}
	services := make([]*registry.Service, 0, len(serviceMap))
	for _, service := range serviceMap {
		services = append(services, service)
	}
	return services, nil
}

func decodeMDNSTXT(fields []string) (*mdnsTXT, error) {
	compressed, err := hex.DecodeString(strings.Join(fields, ""))
	if err != nil {
		return nil, err
	}
	reader, err := zlib.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	var txt mdnsTXT
	if err := json.Unmarshal(data, &txt); err != nil {
		return nil, err
	}
	return &txt, nil
}

func newRegistry() registry.Registry {
	return &interfaceRegistry{
		iface:   mdnsIface,
		domain:  "micro",
		options: *registry.NewOptions(registry.Timeout(2 * time.Second)),
		records: map[string]*registry.Service{},
	}
}

func cleanEnvironment(extra map[string]string) []string {
	environment := make([]string, 0, len(os.Environ())+len(extra))
	for _, value := range os.Environ() {
		key := strings.SplitN(value, "=", 2)[0]
		if strings.HasPrefix(key, "MICRO_") || strings.HasPrefix(key, "INTEROP_") {
			continue
		}
		environment = append(environment, value)
	}
	for key, value := range extra {
		environment = append(environment, key+"="+value)
	}
	return environment
}

type rustProcess struct {
	command *exec.Cmd
	stdout  io.ReadCloser
	stderr  *bytes.Buffer
	output  *lockedBuffer
	events  chan map[string]any
	name    string
}

type lockedBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(value []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, _ = b.buffer.Write(value)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func startRust(t *testing.T, arguments []string, environment map[string]string, expectReady bool) *rustProcess {
	t.Helper()
	command := exec.Command(rustBinary, arguments...)
	command.Env = cleanEnvironment(environment)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := new(bytes.Buffer)
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		t.Fatalf("start Rust peer: %v", err)
	}
	process := &rustProcess{
		command: command,
		stdout:  stdout,
		stderr:  stderr,
		output:  &lockedBuffer{},
		events:  make(chan map[string]any, 16),
		name:    strings.Join(arguments, " "),
	}
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			process.output.Write([]byte(line + "\n"))
			var value map[string]any
			if json.Unmarshal([]byte(strings.TrimSpace(line)), &value) == nil {
				process.events <- value
			}
		}
		close(process.events)
	}()
	t.Cleanup(func() {
		_ = command.Process.Signal(os.Interrupt)
		done := make(chan error, 1)
		go func() { done <- command.Wait() }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			_ = command.Process.Kill()
			<-done
		}
		if t.Failed() {
			t.Logf("Rust %s stdout:\n%s", process.name, process.output.String())
			t.Logf("Rust %s stderr:\n%s", process.name, stderr.String())
		}
	})
	if expectReady {
		ready := readJSONLine(t, process)
		if ready["event"] != "ready" {
			t.Fatalf("Rust %s did not report ready: %#v", process.name, ready)
		}
	}
	return process
}

func readJSONLine(t *testing.T, process *rustProcess) map[string]any {
	t.Helper()
	select {
	case value, ok := <-process.events:
		if !ok {
			t.Fatalf("Rust process exited before writing JSON\nstdout:\n%s\nstderr:\n%s", process.output.String(), process.stderr.String())
		}
		return value
	case <-time.After(waitTimeout):
		t.Fatalf("timed out waiting for Rust output\nstdout:\n%s\nstderr:\n%s", process.output.String(), process.stderr.String())
	}
	return nil
}

func rustEnvironment(service, httpVersion string, extra map[string]string) map[string]string {
	environment := map[string]string{
		"MICRO_REGISTRY":           "mdns",
		"MICRO_REGISTRY_INTERFACE": mdnsIP,
		"MICRO_SERVER_ADDRESS":     mdnsIP + ":0",
		"MICRO_HTTP_VERSION":       httpVersion,
		"MICRO_LOG_LEVEL":          "warn",
		"INTEROP_SERVICE":          service,
	}
	for key, value := range extra {
		environment[key] = value
	}
	return environment
}

func runRust(t *testing.T, arguments []string, environment map[string]string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	command := exec.CommandContext(ctx, rustBinary, arguments...)
	command.Env = cleanEnvironment(environment)
	output, err := command.CombinedOutput()
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			t.Fatalf("Rust %s timed out\n%s", strings.Join(arguments, " "), output)
		}
		t.Fatalf("Rust %s failed: %v\n%s", strings.Join(arguments, " "), err, output)
	}
	return output
}

func decodeRustJSON(t *testing.T, output []byte, target any) {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	for index := len(lines) - 1; index >= 0; index-- {
		line := strings.TrimSpace(lines[index])
		if !strings.HasPrefix(line, "{") && !strings.HasPrefix(line, "[") {
			continue
		}
		if err := json.Unmarshal([]byte(line), target); err == nil {
			return
		}
	}
	t.Fatalf("decode Rust JSON %q: no JSON value found", output)
}

type goPeer struct {
	service micro.Service
	name    string
}

func startGoServer(t *testing.T, reg registry.Registry, name string, handler any) *goPeer {
	t.Helper()
	return startGoServerWithTransport(t, reg, name, handler, nil)
}

func startGoServerWithTransport(t *testing.T, reg registry.Registry, name string, handler any, wire transport.Transport) *goPeer {
	t.Helper()
	options := []micro.Option{
		micro.Server(server.NewRPCServer()),
		micro.Name(name),
		micro.Version("1.0.0"),
		micro.Address(mdnsIP + ":0"),
		micro.Registry(reg),
	}
	if wire != nil {
		options = append(options, micro.Transport(wire))
	}
	service := micro.NewService(
		options...,
	)
	if err := debugproto.RegisterDebugHandler(service.Server(), debughandler.NewHandler(service.Client())); err != nil {
		t.Fatalf("register Go Debug handler: %v", err)
	}
	if err := micro.RegisterHandler(service.Server(), handler); err != nil {
		t.Fatalf("register Go handler: %v", err)
	}
	if err := service.Server().Start(); err != nil {
		t.Fatalf("start Go server: %v", err)
	}
	peer := &goPeer{service: service, name: name}
	t.Cleanup(func() {
		_ = service.Server().Stop()
	})
	return peer
}

func goClient(reg registry.Registry, h2 bool) client.Client {
	var wire transport.Transport = transport.NewHTTPTransport()
	if h2 {
		wire = h2transport.New()
	}
	return client.NewClient(
		client.Registry(reg),
		client.Transport(wire),
		client.Retries(0),
	)
}

func goGrpcClient(reg registry.Registry) client.Client {
	return client.NewClient(
		client.Registry(reg),
		client.Transport(grpctransport.NewTransport()),
		client.Retries(0),
	)
}

func waitForNodes(t *testing.T, reg registry.Registry, service string, count int) []*registry.Node {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	var lastError error
	var lastCount int
	var lastNodes []*registry.Node
	for time.Now().Before(deadline) {
		services, err := reg.GetService(service)
		if err == nil {
			var nodes []*registry.Node
			for _, record := range services {
				if record.Name == service {
					nodes = append(nodes, record.Nodes...)
				}
			}
			lastCount = len(nodes)
			lastNodes = nodes
			if len(nodes) >= count {
				return nodes
			}
		} else {
			lastError = err
		}
		time.Sleep(200 * time.Millisecond)
	}
	summary := make([]string, 0, len(lastNodes))
	for _, node := range lastNodes {
		summary = append(summary, node.Id+"@"+node.Address)
	}
	t.Fatalf("service %s exposed %d nodes, want %d; registry error: %v; nodes: %v", service, lastCount, count, lastError, summary)
	return nil
}

func call(
	t *testing.T,
	reg registry.Registry,
	h2 bool,
	service string,
	endpoint string,
	request any,
	response any,
	contentType string,
	id string,
) error {
	t.Helper()
	ctx := metadata.Set(context.Background(), "Micro-Id", id)
	ctx, cancel := context.WithTimeout(ctx, waitTimeout)
	defer cancel()
	wire := goClient(reg, h2)
	rpcRequest := wire.NewRequest(
		service,
		endpoint,
		request,
		client.WithContentType(contentType),
	)
	return wire.Call(ctx, rpcRequest, response)
}

type HelloRequest struct {
	Name string `json:"name"`
}

type HelloResponse struct {
	Greeting string `json:"greeting"`
	TraceID  string `json:"trace_id"`
}

type HeaderResponse struct {
	Timeout string `json:"timeout"`
	Accept  string `json:"accept"`
}

type ProtoHelloRequest struct {
	Name string `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
}

func (message *ProtoHelloRequest) Reset()         { *message = ProtoHelloRequest{} }
func (message *ProtoHelloRequest) String() string { return proto.CompactTextString(message) }
func (*ProtoHelloRequest) ProtoMessage()          {}

type ProtoHelloResponse struct {
	Greeting string `protobuf:"bytes,1,opt,name=greeting,proto3" json:"greeting,omitempty"`
	TraceID  string `protobuf:"bytes,2,opt,name=trace_id,json=traceId,proto3" json:"trace_id,omitempty"`
}

func (message *ProtoHelloResponse) Reset()         { *message = ProtoHelloResponse{} }
func (message *ProtoHelloResponse) String() string { return proto.CompactTextString(message) }
func (*ProtoHelloResponse) ProtoMessage()          {}

type StreamMessage struct {
	Sequence int32  `json:"sequence"`
	Source   string `json:"source"`
}

type errorEnvelope struct {
	ID     string `json:"id"`
	Code   int32  `json:"code"`
	Detail string `json:"detail"`
	Status string `json:"status"`
}

type Greeter struct{}

func (greeter *Greeter) Hello(ctx context.Context, request *HelloRequest, response *HelloResponse) error {
	response.Greeting = fmt.Sprintf("hello %s from go", request.Name)
	response.TraceID, _ = metadata.Get(ctx, "Micro-Id")
	return nil
}

func (greeter *Greeter) Headers(ctx context.Context, _ *HelloRequest, response *HeaderResponse) error {
	response.Timeout, _ = metadata.Get(ctx, "Timeout")
	response.Accept, _ = metadata.Get(ctx, "Accept")
	return nil
}

func (greeter *Greeter) ProtoHello(ctx context.Context, request *ProtoHelloRequest, response *ProtoHelloResponse) error {
	response.Greeting = fmt.Sprintf("hello %s from go", request.Name)
	response.TraceID, _ = metadata.Get(ctx, "Micro-Id")
	return nil
}

func (greeter *Greeter) Forbidden(context.Context, *HelloRequest, *HelloResponse) error {
	return merrors.Forbidden("interop.go", "go forbidden")
}

func (greeter *Greeter) NotFound(context.Context, *HelloRequest, *HelloResponse) error {
	return merrors.NotFound("interop.go", "go missing")
}

func (greeter *Greeter) Stream(_ context.Context, stream server.Stream) error {
	for {
		request := new(StreamMessage)
		if err := stream.Recv(request); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if err := stream.Send(&StreamMessage{
			Sequence: request.Sequence,
			Source:   "go:" + request.Source,
		}); err != nil {
			return err
		}
	}
}

func (greeter *Greeter) StreamError(_ context.Context, stream server.Stream) error {
	request := new(StreamMessage)
	if err := stream.Recv(request); err != nil {
		return err
	}
	if err := stream.Send(&StreamMessage{
		Sequence: request.Sequence,
		Source:   "go:before-error",
	}); err != nil {
		return err
	}
	return merrors.Conflict("interop.go", "go stream conflict")
}

func TestM1Interop(t *testing.T) {
	t.Run("Discovery", testDiscovery)
	t.Run("MDNSDirectQueries", testMDNSDirectQueries)
	t.Run("MDNSEnumeration", testMDNSEnumeration)
	t.Run("DebugHealth", testDebugHealth)
	t.Run("DebugStats", testDebugStats)
	t.Run("DebugTrace", testDebugTrace)
	t.Run("DebugLog", testDebugLog)
	t.Run("DebugMessageBus", testDebugMessageBus)
	t.Run("JSON_HTTP1", testJSONHTTP1)
	t.Run("Headers", testHeaderParity)
	t.Run("Protobuf_HTTP1", testProtobufHTTP1)
	t.Run("H2C", testH2C)
	t.Run("GRPC", testGrpcTransport)
	t.Run("Errors", testErrors)
	t.Run("HTTPBroker", testHTTPBroker)
}

func testDebugHealth(t *testing.T) {
	t.Run("GoToRust", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("health-rust")
		process := startRust(t, []string{"server"}, rustEnvironment(name, "http1", map[string]string{
			"MICRO_LOG_LEVEL": "debug",
		}), true)
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()
		wire := goClient(reg, false)
		request := wire.NewRequest(name, "Debug.Health", &debugproto.HealthRequest{}, client.WithContentType(protoContentType))
		response := new(debugproto.HealthResponse)
		if err := wire.Call(ctx, request, response); err != nil {
			t.Fatalf("Debug.Health Go→Rust call failed: %v\nRust stdout:\n%s\nRust stderr:\n%s", err, process.output.String(), process.stderr.String())
		}
		if response.Status != "ok" {
			t.Fatalf("Debug.Health status = %q, want ok", response.Status)
		}
	})

	t.Run("RustToGo", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("health-go")
		_ = startGoServer(t, reg, name, &Greeter{})
		output := runRust(t, []string{"health"}, rustEnvironment(name, "http1", nil))
		var response map[string]string
		decodeRustJSON(t, output, &response)
		if response["status"] != "ok" {
			t.Fatalf("Debug.Health response = %#v", response)
		}
	})
}

func testGrpcTransport(t *testing.T) {
	t.Run("GoToRust", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("grpc-rust")
		_ = startRust(t, []string{"server"}, rustEnvironment(name, "http1", map[string]string{
			"MICRO_TRANSPORT": "grpc",
		}), true)
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()
		wire := goGrpcClient(reg)
		request := wire.NewRequest(name, "Greeter.Hello", &HelloRequest{Name: "go"}, client.WithContentType(jsonContentType))
		response := new(HelloResponse)
		if err := wire.Call(ctx, request, response); err != nil {
			t.Fatal(err)
		}
		if response.Greeting != "hello go from rust" {
			t.Fatalf("unexpected gRPC response: %#v", response)
		}
	})

	t.Run("RustToGo", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("grpc-go")
		_ = startGoServerWithTransport(t, reg, name, &Greeter{}, grpctransport.NewTransport())
		output := runRust(t, []string{"call-json"}, rustEnvironment(name, "http1", map[string]string{
			"MICRO_TRANSPORT": "grpc",
			"MICRO_LOG_LEVEL": "debug",
		}))
		var response HelloResponse
		decodeRustJSON(t, output, &response)
		if response.Greeting != "hello go from go" {
			t.Fatalf("unexpected gRPC response: %#v", response)
		}
	})
}

func testDebugStats(t *testing.T) {
	t.Run("GoToRust", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("stats-rust")
		_ = startRust(t, []string{"server"}, rustEnvironment(name, "http1", nil), true)
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()
		wire := goClient(reg, false)
		request := wire.NewRequest(name, "Debug.Stats", &debugproto.StatsRequest{}, client.WithContentType(protoContentType))
		response := new(debugproto.StatsResponse)
		if err := wire.Call(ctx, request, response); err != nil {
			t.Fatalf("Debug.Stats Go→Rust call failed: %v", err)
		}
		if response.Started == 0 || response.Requests != 0 || response.Errors != 0 {
			t.Fatalf("unexpected Debug.Stats response: %#v", response)
		}
	})
}

func testDebugTrace(t *testing.T) {
	t.Run("GoToRust", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("trace-rust")
		_ = startRust(t, []string{"server"}, rustEnvironment(name, "http1", nil), true)
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()
		ctx = metadata.Set(ctx, "Micro-Trace-Id", "trace-go-rust")
		ctx = metadata.Set(ctx, "Micro-Span-Id", "parent-go-rust")
		wire := goClient(reg, false)
		helloRequest := wire.NewRequest(name, "Greeter.Hello", &HelloRequest{Name: "go"}, client.WithContentType(jsonContentType))
		if err := wire.Call(ctx, helloRequest, new(HelloResponse)); err != nil {
			t.Fatalf("trace seed call failed: %v", err)
		}
		request := wire.NewRequest(name, "Debug.Trace", &debugproto.TraceRequest{Id: "trace-go-rust"}, client.WithContentType(protoContentType))
		response := new(debugproto.TraceResponse)
		if err := wire.Call(ctx, request, response); err != nil {
			t.Fatalf("Debug.Trace Go→Rust call failed: %v", err)
		}
		found := false
		for _, span := range response.Spans {
			if span.Trace == "trace-go-rust" && span.Name == name+".Greeter.Hello" && span.Parent == "parent-go-rust" {
				found = true
			}
		}
		if !found {
			t.Fatalf("Debug.Trace spans missing %s.Greeter.Hello: %#v", name, response.Spans)
		}
	})
}

func testDebugLog(t *testing.T) {
	// HTTP/1.1 streams are Rust-only after the hyper redesign; exercise Debug.Log
	// against the H2C framed adapter instead of official Go HTTP/1.1 streams.
	t.Run("GoToRust", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("log-rust")
		_ = startRust(t, []string{"server"}, rustEnvironment(name, "h2c", map[string]string{
			"MICRO_LOG_LEVEL": "debug",
		}), true)
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()
		wire := goClient(reg, true)
		stream, err := debugproto.NewDebugService(name, wire).Log(ctx, &debugproto.LogRequest{Count: 5})
		if err != nil {
			t.Fatalf("Debug.Log open failed: %v", err)
		}
		defer stream.Close()
		record, err := stream.Recv()
		if err != nil {
			t.Fatalf("Debug.Log recv failed: %v", err)
		}
		if record.Message == "" {
			t.Fatalf("Debug.Log returned an empty record: %#v", record)
		}
	})
}

func testDebugMessageBus(t *testing.T) {
	// Same as Debug.Log: keep Go→Rust coverage on H2C framed, not HTTP/1.1.
	t.Run("GoToRust", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("bus-rust")
		_ = startRust(t, []string{"server"}, rustEnvironment(name, "h2c", nil), true)
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()
		wire := goClient(reg, true)
		stream, err := debugproto.NewDebugService(name, wire).MessageBus(ctx)
		if err != nil {
			t.Fatalf("Debug.MessageBus open failed: %v", err)
		}
		defer stream.Close()
		if err := stream.Send(&debugproto.BusMsg{Msg: "ping"}); err != nil {
			t.Fatalf("Debug.MessageBus send failed: %v", err)
		}
		reply, err := stream.Recv()
		if err != nil {
			t.Fatalf("Debug.MessageBus recv failed: %v", err)
		}
		if reply.Msg != "Request received!" {
			t.Fatalf("Debug.MessageBus reply = %q", reply.Msg)
		}
	})
}

func testDiscovery(t *testing.T) {
	reg := newRegistry()
	name := uniqueName("mesh")
	_ = startRust(t, []string{"server"}, rustEnvironment(name, "http1", nil), true)
	_ = startGoServer(t, reg, name, &Greeter{})
	nodes := waitForNodes(t, reg, name, 2)
	addresses := map[string]bool{}
	for _, node := range nodes {
		addresses[node.Address] = true
	}
	if len(addresses) != 2 {
		t.Fatalf("want two distinct addresses, got %#v", addresses)
	}
}

func queryMDNS(t *testing.T, name string, qtype uint16, done func(dns.RR) bool) []dns.RR {
	t.Helper()
	connection, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP(mdnsIP)})
	if err != nil {
		t.Fatalf("bind mdns query socket: %v", err)
	}
	defer connection.Close()
	packetConnection := ipv4.NewPacketConn(connection)
	if err := packetConnection.SetMulticastInterface(mdnsIface); err != nil {
		t.Fatalf("set mdns interface: %v", err)
	}
	if err := packetConnection.SetMulticastLoopback(true); err != nil {
		t.Fatalf("set mdns loopback: %v", err)
	}

	query := new(dns.Msg)
	query.SetQuestion(dns.Fqdn(name), qtype)
	query.RecursionDesired = false
	query.Question[0].Qclass |= 1 << 15
	wire, err := query.Pack()
	if err != nil {
		t.Fatalf("pack mdns query: %v", err)
	}
	group := &net.UDPAddr{IP: net.ParseIP("224.0.0.251"), Port: 5353}
	if _, err := connection.WriteToUDP(wire, group); err != nil {
		t.Fatalf("send mdns query: %v", err)
	}
	_ = connection.SetReadDeadline(time.Now().Add(2 * time.Second))

	var answers []dns.RR
	for {
		buffer := make([]byte, 65536)
		read, _, err := connection.ReadFromUDP(buffer)
		if err != nil {
			return answers
		}
		message := new(dns.Msg)
		if message.Unpack(buffer[:read]) != nil || !message.Response {
			continue
		}
		matched := false
		for _, question := range message.Question {
			if strings.EqualFold(strings.TrimSuffix(question.Name, "."), strings.TrimSuffix(name, ".")) &&
				(question.Qtype == qtype || qtype == dns.TypeANY) {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		answers = append(answers, append(message.Answer, message.Extra...)...)
		if done == nil {
			return answers
		}
		for _, answer := range answers {
			if done(answer) {
				return answers
			}
		}
	}
}

func testMDNSDirectQueries(t *testing.T) {
	name := uniqueName("mdns-direct")
	_ = startRust(t, []string{"server"}, rustEnvironment(name, "http1", nil), true)

	answers := queryMDNS(t, name+".micro.", dns.TypePTR, nil)
	var instance string
	var host string
	for _, answer := range answers {
		switch value := answer.(type) {
		case *dns.PTR:
			instance = value.Ptr
		case *dns.SRV:
			host = value.Target
		}
	}
	if instance == "" || host == "" {
		t.Fatalf("PTR response missing instance or host: %#v", answers)
	}

	srvAnswers := queryMDNS(t, instance, dns.TypeSRV, func(answer dns.RR) bool {
		_, ok := answer.(*dns.SRV)
		return ok
	})
	var srv *dns.SRV
	for _, answer := range srvAnswers {
		if value, ok := answer.(*dns.SRV); ok {
			srv = value
			break
		}
	}
	if srv == nil || srv.Port == 0 {
		t.Fatalf("SRV query for %s returned %#v", instance, srvAnswers)
	}
	if !strings.EqualFold(strings.TrimSuffix(srv.Target, "."), strings.TrimSuffix(host, ".")) {
		t.Fatalf("SRV target %q does not match announced host %q", srv.Target, host)
	}

	txtAnswers := queryMDNS(t, instance, dns.TypeTXT, func(answer dns.RR) bool {
		_, ok := answer.(*dns.TXT)
		return ok
	})
	var txt *dns.TXT
	for _, answer := range txtAnswers {
		if value, ok := answer.(*dns.TXT); ok {
			txt = value
			break
		}
	}
	if txt == nil {
		t.Fatalf("TXT query for %s returned %#v", instance, txtAnswers)
	}
	decoded, err := decodeMDNSTXT(txt.Txt)
	if err != nil || decoded.Service != name {
		t.Fatalf("TXT query decoded %#v, err %v; want service %s", decoded, err, name)
	}

	addressAnswers := queryMDNS(t, host, dns.TypeA, func(answer dns.RR) bool {
		_, ok := answer.(*dns.A)
		return ok
	})
	var address net.IP
	for _, answer := range addressAnswers {
		if value, ok := answer.(*dns.A); ok {
			address = value.A
			break
		}
	}
	if address == nil || !address.Equal(net.ParseIP(mdnsIP)) {
		t.Fatalf("A query for %s returned %v, want %s", host, address, mdnsIP)
	}
}

func testMDNSEnumeration(t *testing.T) {
	name := uniqueName("mdns-enum")
	_ = startRust(t, []string{"server"}, rustEnvironment(name, "http1", nil), true)

	enumeration := queryMDNS(t, "_services._dns-sd._udp.micro.", dns.TypePTR, func(answer dns.RR) bool {
		_, ok := answer.(*dns.PTR)
		return ok
	})
	var wildcard string
	for _, answer := range enumeration {
		if value, ok := answer.(*dns.PTR); ok {
			wildcard = value.Ptr
			break
		}
	}
	if strings.TrimSuffix(wildcard, ".") != "_services.micro" {
		t.Fatalf("DNS-SD enumeration returned %q, want _services.micro.", wildcard)
	}

	instances := queryMDNS(t, wildcard, dns.TypePTR, func(answer dns.RR) bool {
		_, ok := answer.(*dns.PTR)
		return ok
	})
	var instance string
	for _, answer := range instances {
		if value, ok := answer.(*dns.PTR); ok {
			instance = value.Ptr
			break
		}
	}
	derived := strings.TrimSuffix(strings.TrimSuffix(instance, "."), "._services.micro")
	if derived != name {
		t.Fatalf("wildcard PTR %q does not enumerate service %s", instance, name)
	}
}

func testJSONHTTP1(t *testing.T) {
	t.Run("GoToRust", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("json-rust")
		_ = startRust(t, []string{"server"}, rustEnvironment(name, "http1", nil), true)
		var response HelloResponse
		id := "go-to-rust-json"
		if err := call(t, reg, false, name, "Greeter.Hello", &HelloRequest{Name: "go"}, &response, jsonContentType, id); err != nil {
			t.Fatal(err)
		}
		if response.Greeting != "hello go from rust" || response.TraceID == "" {
			t.Fatalf("unexpected response: %#v", response)
		}
	})

	t.Run("RustToGo", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("json-go")
		_ = startGoServer(t, reg, name, &Greeter{})
		output := runRust(t, []string{"call-json"}, rustEnvironment(name, "http1", nil))
		var response HelloResponse
		decodeRustJSON(t, output, &response)
		if response.Greeting != "hello go from go" || response.TraceID == "" {
			t.Fatalf("unexpected response: %#v", response)
		}
	})
}

func testHeaderParity(t *testing.T) {
	t.Run("RustToGo", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("headers-go")
		_ = startGoServer(t, reg, name, &Greeter{})
		output := runRust(t, []string{"call-headers"}, rustEnvironment(name, "http1", nil))
		var response HeaderResponse
		decodeRustJSON(t, output, &response)
		if response.Accept != jsonContentType {
			t.Fatalf("Accept header = %q, want %q", response.Accept, jsonContentType)
		}
		nanos, err := strconv.ParseUint(response.Timeout, 10, 64)
		if err != nil {
			t.Fatalf("Timeout header %q is not a uint: %v", response.Timeout, err)
		}
		if nanos != uint64(5*time.Second) {
			t.Fatalf("Timeout header = %d ns, want %d", nanos, 5*time.Second)
		}
	})

	t.Run("GoToRustMetadata", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("headers-rust")
		_ = startRust(t, []string{"server"}, rustEnvironment(name, "http1", nil), true)
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()
		ctx = metadata.Set(ctx, "Micro-Auth", "go-auth")
		wire := goClient(reg, false)
		request := wire.NewRequest(name, "Greeter.Hello", &HelloRequest{Name: "go"}, client.WithContentType(jsonContentType))
		response := new(HelloResponse)
		if err := wire.Call(ctx, request, response); err != nil {
			t.Fatalf("Go→Rust header call failed: %v", err)
		}
		if response.TraceID != "go-auth" {
			t.Fatalf("Rust context Micro-Auth = %q, want go-auth", response.TraceID)
		}
	})
}

func testProtobufHTTP1(t *testing.T) {
	t.Run("GoToRust", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("proto-rust")
		_ = startRust(t, []string{"server"}, rustEnvironment(name, "http1", nil), true)
		var response ProtoHelloResponse
		id := "go-to-rust-proto"
		if err := call(t, reg, false, name, "Greeter.ProtoHello", &ProtoHelloRequest{Name: "go"}, &response, protoContentType, id); err != nil {
			t.Fatal(err)
		}
		if response.Greeting != "hello go from rust" || response.TraceID == "" {
			t.Fatalf("unexpected protobuf response: %#v", response)
		}
	})

	t.Run("RustToGo", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("proto-go")
		_ = startGoServer(t, reg, name, &Greeter{})
		output := runRust(t, []string{"call-proto"}, rustEnvironment(name, "http1", nil))
		var response HelloResponse
		decodeRustJSON(t, output, &response)
		if response.Greeting != "hello go from go" || response.TraceID == "" {
			t.Fatalf("unexpected protobuf response: %#v", response)
		}
	})
}

func testH2C(t *testing.T) {
	t.Run("GoToRustProbe", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("h2-probe-rust")
		_ = startRust(t, []string{"server"}, rustEnvironment(name, "h2c", nil), true)
		var response HelloResponse
		if err := call(t, reg, true, name, "Greeter.Hello", &HelloRequest{Name: "go"}, &response, jsonContentType, "h2-go-to-rust"); err != nil {
			t.Fatal(err)
		}
		if response.Greeting != "hello go from rust" {
			t.Fatalf("unexpected H2 response: %#v", response)
		}
	})

	t.Run("RustToGoProbe", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("h2-probe-go")
		_ = startGoServer(t, reg, name, &Greeter{})
		output := runRust(t, []string{"call-json"}, rustEnvironment(name, "h2c", nil))
		var response HelloResponse
		decodeRustJSON(t, output, &response)
		if response.Greeting != "hello go from go" {
			t.Fatalf("unexpected H2 response: %#v", response)
		}
	})

	t.Run("GoToRustStream", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("h2-stream-rust")
		_ = startRust(t, []string{"server"}, rustEnvironment(name, "h2c", nil), true)
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()
		wire := goClient(reg, true)
		request := wire.NewRequest(name, "Greeter.Stream", &StreamMessage{Sequence: 1, Source: "go"}, client.WithContentType(jsonContentType))
		stream, err := wire.Stream(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		if err := stream.Send(&StreamMessage{Sequence: 1, Source: "go"}); err != nil {
			t.Fatal(err)
		}
		var first StreamMessage
		if err := stream.Recv(&first); err != nil {
			t.Fatal(err)
		}
		if first.Source != "rust:go" {
			t.Fatalf("unexpected H2 stream response: %#v", first)
		}
	})

	t.Run("RustToGoStream", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("h2-stream-go")
		_ = startGoServer(t, reg, name, &Greeter{})
		output := runRust(t, []string{"stream"}, rustEnvironment(name, "h2c", nil))
		var messages []StreamMessage
		decodeRustJSON(t, output, &messages)
		if len(messages) != 2 || messages[0].Source != "go:rust" {
			t.Fatalf("unexpected H2 stream response: %#v", messages)
		}
	})
}

func testErrors(t *testing.T) {
	t.Run("GoToRust", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("errors-rust")
		_ = startRust(t, []string{"server"}, rustEnvironment(name, "http1", nil), true)
		var response HelloResponse
		err := call(t, reg, false, name, "Error.Forbidden", &HelloRequest{}, &response, jsonContentType, "go-rust-error")
		parsed := merrors.Parse(err.Error())
		if parsed.Code != 403 || parsed.Id != "interop.rust" || parsed.Detail != "rust forbidden" {
			t.Fatalf("unexpected forbidden error: %#v", parsed)
		}
		err = call(t, reg, false, name, "Missing.Endpoint", &HelloRequest{}, &response, jsonContentType, "go-rust-missing")
		parsed = merrors.Parse(err.Error())
		if parsed.Code != 404 || parsed.Status != "Not Found" {
			t.Fatalf("unexpected missing error: %#v", parsed)
		}

	})

	t.Run("RustToGo", func(t *testing.T) {
		reg := newRegistry()
		name := uniqueName("errors-go")
		_ = startGoServer(t, reg, name, &Greeter{})
		output := runRust(t, []string{"error"}, rustEnvironment(name, "http1", nil))
		var result struct {
			Forbidden errorEnvelope `json:"forbidden"`
			Missing   errorEnvelope `json:"missing"`
		}
		decodeRustJSON(t, output, &result)
		if result.Forbidden.Code != 403 || result.Forbidden.Detail != "go forbidden" ||
			result.Missing.Code != 404 {
			t.Fatalf("unexpected Rust error report: %#v", result)
		}
	})
}

func testHTTPBroker(t *testing.T) {
	topic := uniqueName("events")
	t.Run("GoToRust", func(t *testing.T) {
		reg := newRegistry()
		process := startRust(t, []string{"broker-subscribe"}, rustEnvironment("", "http1", map[string]string{
			"MICRO_BROKER":         "http",
			"MICRO_BROKER_ADDRESS": mdnsIP + ":0",
			"INTEROP_TOPIC":        topic,
		}), true)
		goBroker := broker.NewHttpBroker(
			broker.Addrs(mdnsIP+":0"),
			broker.Registry(reg),
		)
		if err := goBroker.Connect(); err != nil {
			t.Fatal(err)
		}
		defer goBroker.Disconnect()
		deadline := time.Now().Add(waitTimeout)
		var lastError error
		for {
			lastError = goBroker.Publish(topic, &broker.Message{
				Header: map[string]string{"X-Interop": "go"},
				Body:   []byte("from-go"),
			})
			if lastError == nil || time.Now().After(deadline) {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		if lastError != nil {
			t.Fatalf("Go broker publish: %v", lastError)
		}
		value := readJSONLine(t, process)
		if value["body"] != "from-go" {
			t.Fatalf("unexpected Rust broker event: %#v", value)
		}
	})

	t.Run("RustToGo", func(t *testing.T) {
		reg := newRegistry()
		goBroker := broker.NewHttpBroker(
			broker.Addrs(mdnsIP+":0"),
			broker.Registry(reg),
		)
		if err := goBroker.Connect(); err != nil {
			t.Fatal(err)
		}
		defer goBroker.Disconnect()
		received := make(chan string, 1)
		subscription, err := goBroker.Subscribe(topic, func(event broker.Event) error {
			received <- string(event.Message().Body)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer subscription.Unsubscribe()
		output := runRust(t, []string{"broker-publish"}, rustEnvironment("", "http1", map[string]string{
			"MICRO_BROKER":         "http",
			"MICRO_BROKER_ADDRESS": mdnsIP + ":0",
			"INTEROP_TOPIC":        topic,
			"INTEROP_BODY":         "from-rust",
		}))
		var report map[string]any
		decodeRustJSON(t, output, &report)
		if report["event"] != "published" {
			t.Fatalf("unexpected publish report: %#v", report)
		}
		select {
		case body := <-received:
			if body != "from-rust" {
				t.Fatalf("unexpected Go broker event: %q", body)
			}
		case <-time.After(waitTimeout):
			t.Fatal("timed out waiting for Go broker event")
		}
	})
}
