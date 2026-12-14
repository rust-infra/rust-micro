package plugininterop

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	kafkabroker "github.com/micro/plugins/v5/broker/kafka"
	natsbroker "github.com/micro/plugins/v5/broker/nats"
	rabbitbroker "github.com/micro/plugins/v5/broker/rabbitmq"
	redisbroker "github.com/micro/plugins/v5/broker/redis"
	consulregistry "github.com/micro/plugins/v5/registry/consul"
	etcdregistry "github.com/micro/plugins/v5/registry/etcd"
	natsregistry "github.com/micro/plugins/v5/registry/nats"
	"go-micro.dev/v5/broker"
	"go-micro.dev/v5/registry"
)

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func helperPath() string {
	return env("RUST_PLUGIN_HELPER", "../helper/target/debug/plugin-interop")
}

type helperProcess struct {
	command *exec.Cmd
	scanner *bufio.Scanner
	stderr  *bytes.Buffer
}

func startHelper(t *testing.T, args ...string) *helperProcess {
	t.Helper()
	cmd := exec.Command(helperPath(), args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("helper stdout: %v", err)
	}
	stderr := &bytes.Buffer{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	})
	return &helperProcess{
		command: cmd,
		scanner: bufio.NewScanner(stdout),
		stderr:  stderr,
	}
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

func (process *helperProcess) streamLines() <-chan string {
	lines := make(chan string, 32)
	go func() {
		defer close(lines)
		for process.scanner.Scan() {
			lines <- process.scanner.Text()
		}
	}()
	return lines
}

func runHelper(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.Command(helperPath(), args...)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helper %v: %v\n%s", args, err, output)
	}
	return string(output)
}

type brokerResult struct {
	topic      string
	microTopic string
	body       string
	header     string
}

type rustRegistryEvent struct {
	Type    int              `json:"type"`
	Service registry.Service `json:"service"`
}

func brokerFor(t *testing.T, name, address string) broker.Broker {
	t.Helper()
	var instance broker.Broker
	switch name {
	case "nats":
		instance = natsbroker.NewBroker(broker.Addrs(address))
	case "redis":
		instance = redisbroker.NewBroker(broker.Addrs(strings.TrimPrefix(address, "redis://")))
	case "rabbitmq":
		instance = rabbitbroker.NewBroker(broker.Addrs(address))
	case "kafka":
		instance = kafkabroker.NewBroker(broker.Addrs(address))
	default:
		t.Fatalf("unknown broker %s", name)
	}
	if err := instance.Connect(); err != nil {
		t.Fatalf("%s connect: %v", name, err)
	}
	t.Cleanup(func() { _ = instance.Disconnect() })
	return instance
}

func testBrokerCrossLanguage(t *testing.T, name, address string) {
	t.Helper()
	topic := fmt.Sprintf("plugin-%s-%d", name, time.Now().UnixNano())
	goBody := "from-go-" + topic
	rustBody := "from-rust-" + topic

	t.Run("GoToRust", func(t *testing.T) {
		instance := brokerFor(t, name, address)
		process := startHelper(t,
			"broker-subscribe",
			"--broker", name,
			"--address", address,
			"--topic", topic,
		)
		process.line(t, "READY")
		if err := instance.Publish(topic, &broker.Message{
			Header: map[string]string{"X-Interop": "from-go"},
			Body:   []byte(goBody),
		}); err != nil {
			t.Fatalf("publish: %v", err)
		}
		topicLine := process.line(t, "TOPIC:")
		if topicLine != "TOPIC:"+topic {
			t.Fatalf("Rust received topic %q, want %q", topicLine, "TOPIC:"+topic)
		}
		header := process.line(t, "HEADER:")
		if header != "HEADER:from-go" {
			t.Fatalf("Rust received header %q", header)
		}
		line := process.line(t, "BODY:")
		if line != "BODY:"+goBody {
			t.Fatalf("rust received %q, want %q", line, "BODY:"+goBody)
		}
	})

	t.Run("RustToGo", func(t *testing.T) {
		instance := brokerFor(t, name, address)
		received := make(chan brokerResult, 4)
		subscriber, err := instance.Subscribe(topic, func(event broker.Event) error {
			received <- brokerResult{
				topic:      event.Topic(),
				microTopic: event.Message().Header["Micro-Topic"],
				body:       string(event.Message().Body),
				header:     event.Message().Header["X-Interop"],
			}
			return nil
		})
		if err != nil {
			t.Fatalf("subscribe: %v", err)
		}
		t.Cleanup(func() { _ = subscriber.Unsubscribe() })
		time.Sleep(750 * time.Millisecond)
		runHelper(t,
			"broker-publish",
			"--broker", name,
			"--address", address,
			"--topic", topic,
			"--body", rustBody,
			"--header", "X-Interop=from-rust",
		)
		select {
		case message := <-received:
			if message.topic != topic || message.body != rustBody || message.header != "from-rust" {
				t.Fatalf("go received %#v, want topic %q body %q and header from-rust", message, topic, rustBody)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for Rust broker event")
		}
	})

	if name == "nats" || name == "rabbitmq" {
		t.Run("WildcardTopic", func(t *testing.T) {
			prefix := fmt.Sprintf("plugin.%s.wild.%d", name, time.Now().UnixNano())
			pattern := prefix + ".*"
			published := prefix + ".created"

			t.Run("GoToRust", func(t *testing.T) {
				instance := brokerFor(t, name, address)
				process := startHelper(t,
					"broker-subscribe",
					"--broker", name,
					"--address", address,
					"--topic", pattern,
				)
				process.line(t, "READY")
				// NATS registers a wildcard subscription asynchronously on the
				// server; a publish from another connection can otherwise be
				// matched before the subscription is visible.
				time.Sleep(100 * time.Millisecond)
				if err := instance.Publish(published, &broker.Message{
					Header: map[string]string{"X-Interop": "from-go"},
					Body:   []byte(goBody),
				}); err != nil {
					t.Fatalf("publish wildcard: %v", err)
				}
				if got := process.line(t, "TOPIC:"); got != "TOPIC:"+published {
					t.Fatalf("Rust wildcard topic %q, want %q", got, "TOPIC:"+published)
				}
				if name == "rabbitmq" {
					if got := process.line(t, "MICRO_TOPIC:"); got != "MICRO_TOPIC:"+published {
						t.Fatalf("Rust RabbitMQ Micro-Topic %q, want %q", got, "MICRO_TOPIC:"+published)
					}
				}
				if got := process.line(t, "HEADER:"); got != "HEADER:from-go" {
					t.Fatalf("Rust wildcard header %q", got)
				}
				if got := process.line(t, "BODY:"); got != "BODY:"+goBody {
					t.Fatalf("Rust wildcard body %q, want %q", got, "BODY:"+goBody)
				}
			})

			t.Run("RustToGo", func(t *testing.T) {
				instance := brokerFor(t, name, address)
				received := make(chan brokerResult, 4)
				subscriber, err := instance.Subscribe(pattern, func(event broker.Event) error {
					received <- brokerResult{
						topic:      event.Topic(),
						microTopic: event.Message().Header["Micro-Topic"],
						body:       string(event.Message().Body),
						header:     event.Message().Header["X-Interop"],
					}
					return nil
				})
				if err != nil {
					t.Fatalf("subscribe wildcard: %v", err)
				}
				t.Cleanup(func() { _ = subscriber.Unsubscribe() })
				time.Sleep(750 * time.Millisecond)
				runHelper(t,
					"broker-publish",
					"--broker", name,
					"--address", address,
					"--topic", published,
					"--body", rustBody,
					"--header", "X-Interop=from-rust",
				)
				select {
				case message := <-received:
					if message.topic != published || message.body != rustBody || message.header != "from-rust" {
						t.Fatalf("go wildcard received %#v, want topic %q body %q", message, published, rustBody)
					}
					if name == "rabbitmq" && message.microTopic != published {
						t.Fatalf("go RabbitMQ Micro-Topic %q, want %q", message.microTopic, published)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("timed out waiting for Rust wildcard broker event")
				}
			})
		})
	}
}

func TestNATSBrokerCrossLanguage(t *testing.T) {
	testBrokerCrossLanguage(t, "nats", env("MICRO_NATS_URL", "nats://127.0.0.1:4222"))
}

func TestRedisBrokerCrossLanguage(t *testing.T) {
	testBrokerCrossLanguage(t, "redis", env("MICRO_REDIS_URL", "redis://127.0.0.1:6379"))
}

func TestRabbitMQBrokerCrossLanguage(t *testing.T) {
	testBrokerCrossLanguage(t, "rabbitmq", env("MICRO_RABBIT_URL", "amqp://guest:guest@127.0.0.1:5672/%2f"))
}

func testQueueGroupCrossLanguage(t *testing.T, name, address string) {
	t.Helper()
	stamp := time.Now().UnixNano()
	topic := fmt.Sprintf("plugin-%s-queue-%d", name, stamp)
	queue := fmt.Sprintf("plugin-%s-group-%d", name, stamp)
	const count = 8

	helperArgs := []string{
		"broker-subscribe",
		"--broker", name,
		"--address", address,
		"--topic", topic,
		"--queue", queue,
		"--count", strconv.Itoa(count),
	}
	if name == "rabbitmq" {
		helperArgs = append(helperArgs, "--durable")
	}
	process := startHelper(t, helperArgs...)
	process.line(t, "READY")
	rustLines := process.streamLines()

	instance := brokerFor(t, name, address)
	received := make(chan string, count*2)
	options := []broker.SubscribeOption{broker.Queue(queue)}
	if name == "rabbitmq" {
		options = append(options, rabbitbroker.DurableQueue())
	}
	subscriber, err := instance.Subscribe(topic, func(event broker.Event) error {
		received <- string(event.Message().Body)
		return nil
	}, options...)
	if err != nil {
		t.Fatalf("%s queue subscribe: %v", name, err)
	}
	t.Cleanup(func() { _ = subscriber.Unsubscribe() })
	ready := 750 * time.Millisecond
	settle := 3 * time.Second
	if name == "kafka" {
		ready = 5 * time.Second
		settle = 12 * time.Second
	}
	time.Sleep(ready)

	for index := 0; index < count; index++ {
		if err := instance.Publish(topic, &broker.Message{
			Body: []byte(strconv.Itoa(index)),
		}); err != nil {
			t.Fatalf("%s queue publish: %v", name, err)
		}
	}

	got := map[string]int{}
	deadline := time.After(settle)
	for collecting := true; collecting; {
		select {
		case line, ok := <-rustLines:
			if !ok {
				rustLines = nil
			} else if body, found := strings.CutPrefix(line, "BODY:"); found {
				got[body]++
			}
		case body := <-received:
			got[body]++
		case <-deadline:
			collecting = false
		}
	}
	if len(got) != count {
		t.Fatalf("%s delivered %d of %d bodies: %v", name, len(got), count, got)
	}
	for body, times := range got {
		if times != 1 {
			t.Fatalf("%s body %q received %d times", name, body, times)
		}
	}
}

func TestNATSQueueGroupCrossLanguage(t *testing.T) {
	testQueueGroupCrossLanguage(t, "nats", env("MICRO_NATS_URL", "nats://127.0.0.1:4222"))
}

func TestRabbitMQQueueGroupCrossLanguage(t *testing.T) {
	testQueueGroupCrossLanguage(t, "rabbitmq", env("MICRO_RABBIT_URL", "amqp://guest:guest@127.0.0.1:5672/%2f"))
}

func TestKafkaQueueGroupCrossLanguage(t *testing.T) {
	testQueueGroupCrossLanguage(t, "kafka", env("MICRO_KAFKA_URL", "127.0.0.1:9092"))
}

func TestKafkaBrokerCrossLanguage(t *testing.T) {
	address := env("MICRO_KAFKA_URL", "127.0.0.1:9092")
	topic := fmt.Sprintf("plugin-kafka-%d", time.Now().UnixNano())
	goBody := "from-go-" + topic
	rustBody := "from-rust-" + topic

	t.Run("GoToRust", func(t *testing.T) {
		process := startHelper(t,
			"broker-subscribe",
			"--broker", "kafka",
			"--address", address,
			"--topic", topic,
		)
		process.line(t, "READY")
		time.Sleep(1500 * time.Millisecond)
		instance := brokerFor(t, "kafka", address)
		for attempt := 0; attempt < 3; attempt++ {
			if err := instance.Publish(topic, &broker.Message{
				Header: map[string]string{"X-Interop": "from-go"},
				Body:   []byte(goBody),
			}); err != nil {
				t.Fatalf("publish: %v", err)
			}
			// The helper prints BODY only after receiving the event; a failed
			// early publish is retried while the consumer establishes its offset.
			time.Sleep(500 * time.Millisecond)
		}
		header := process.line(t, "HEADER:")
		if header != "HEADER:from-go" {
			t.Fatalf("Rust received header %q", header)
		}
		line := process.line(t, "BODY:")
		if line != "BODY:"+goBody {
			t.Fatalf("rust received %q, want %q", line, "BODY:"+goBody)
		}
	})

	t.Run("RustToGo", func(t *testing.T) {
		instance := brokerFor(t, "kafka", address)
		received := make(chan brokerResult, 4)
		subscriber, err := instance.Subscribe(topic, func(event broker.Event) error {
			received <- brokerResult{
				body:   string(event.Message().Body),
				header: event.Message().Header["X-Interop"],
			}
			return nil
		})
		if err != nil {
			t.Fatalf("subscribe: %v", err)
		}
		t.Cleanup(func() { _ = subscriber.Unsubscribe() })
		time.Sleep(3 * time.Second)
		for attempt := 0; attempt < 5; attempt++ {
			runHelper(t,
				"broker-publish",
				"--broker", "kafka",
				"--address", address,
				"--topic", topic,
				"--body", rustBody,
				"--header", "X-Interop=from-rust",
			)
			select {
			case message := <-received:
				if message.body != rustBody || message.header != "from-rust" {
					t.Fatalf("go received %#v, want body %q and header from-rust", message, rustBody)
				}
				return
			case <-time.After(2 * time.Second):
			}
		}
		t.Fatal("timed out waiting for Rust Kafka event")
	})
}

func registryFor(t *testing.T, name, address string) registry.Registry {
	t.Helper()
	hostPort := strings.TrimPrefix(strings.TrimPrefix(address, "http://"), "https://")
	var instance registry.Registry
	switch name {
	case "consul":
		instance = consulregistry.NewRegistry(registry.Addrs(hostPort))
	case "etcd":
		instance = etcdregistry.NewRegistry(registry.Addrs(hostPort))
	case "nats":
		instance = natsregistry.NewRegistry(registry.Addrs(address), registry.Timeout(time.Second))
	default:
		t.Fatalf("unknown registry %s", name)
	}
	return instance
}

func testRegistryCrossLanguage(t *testing.T, name, address string) {
	t.Helper()
	instance := registryFor(t, name, address)
	goService := &registry.Service{
		Name:      "go-" + name,
		Version:   "v1",
		Endpoints: []*registry.Endpoint{{Name: "GoService.Ping"}},
		Nodes: []*registry.Node{{
			Id:       fmt.Sprintf("go-%s-%d", name, time.Now().UnixNano()),
			Address:  "127.0.0.1:19101",
			Metadata: map[string]string{"region": "from-go"},
		}},
	}
	// The etcd plugin dereferences a nil lease unless a TTL is supplied.
	if err := instance.Register(goService, registry.RegisterTTL(30*time.Second)); err != nil {
		t.Fatalf("go register: %v", err)
	}
	t.Cleanup(func() { _ = instance.Deregister(goService) })
	raw := runHelper(t,
		"registry-get",
		"--registry", name,
		"--address", address,
		"--service", goService.Name,
	)
	var found registry.Service
	if err := json.Unmarshal([]byte(raw), &found); err != nil {
		t.Fatalf("decode Rust registry result: %v\n%s", err, raw)
	}
	if len(found.Nodes) == 0 || found.Nodes[0].Address != "127.0.0.1:19101" {
		t.Fatalf("Rust did not see Go node: %s", raw)
	}
	if found.Nodes[0].Metadata["region"] != "from-go" || len(found.Endpoints) == 0 || found.Endpoints[0].Name != "GoService.Ping" {
		t.Fatalf("Rust lost Go registry metadata or endpoints: %s", raw)
	}

	rustService := &registry.Service{
		Name:    "rust-" + name,
		Version: "v1",
		Nodes: []*registry.Node{{
			Id:       fmt.Sprintf("rust-%s-%d", name, time.Now().UnixNano()),
			Address:  "127.0.0.1:19102",
			Metadata: map[string]string{"region": "from-rust"},
		}},
	}
	registerArgs := []string{
		"registry-register",
		"--registry", name,
		"--address", address,
		"--service", rustService.Name,
		"--node-id", rustService.Nodes[0].Id,
		"--node-address", rustService.Nodes[0].Address,
		"--metadata", "region=from-rust",
	}
	if name == "nats" {
		process := startHelper(t, append(registerArgs, "--hold")...)
		process.line(t, "OK")
		process.line(t, "READY")
	} else {
		runHelper(t, registerArgs...)
		t.Cleanup(func() {
			runHelper(t,
				"registry-deregister",
				"--registry", name,
				"--address", address,
				"--service", rustService.Name,
				"--node-id", rustService.Nodes[0].Id,
				"--node-address", rustService.Nodes[0].Address,
			)
		})
	}
	services, err := instance.GetService(rustService.Name)
	if err != nil {
		t.Fatalf("go get Rust service: %v", err)
	}
	if len(services) == 0 || len(services[0].Nodes) == 0 || services[0].Nodes[0].Address != "127.0.0.1:19102" {
		t.Fatalf("Go did not see Rust node: %#v", services)
	}
	if services[0].Nodes[0].Metadata["region"] != "from-rust" || len(services[0].Endpoints) == 0 || services[0].Endpoints[0].Name != rustService.Name+".Plugin" {
		t.Fatalf("Go lost Rust registry metadata or endpoints: %#v", services)
	}

	if name == "etcd" {
		t.Run("RustMultiNode", func(t *testing.T) {
			serviceName := fmt.Sprintf("multi-node-%s-%d", name, time.Now().UnixNano())
			node1 := &registry.Node{Id: serviceName + "-1", Address: "127.0.0.1:19401"}
			node2 := &registry.Node{Id: serviceName + "-2", Address: "127.0.0.1:19402"}
			runHelper(t,
				"registry-register",
				"--registry", name,
				"--address", address,
				"--service", serviceName,
				"--node-id", node1.Id,
				"--node-address", node1.Address,
				"--second-node-id", node2.Id,
				"--second-node-address", node2.Address,
				"--ttl", "30",
			)
			t.Cleanup(func() {
				runHelper(t,
					"registry-deregister",
					"--registry", name,
					"--address", address,
					"--service", serviceName,
					"--node-id", node1.Id,
					"--node-address", node1.Address,
					"--second-node-id", node2.Id,
					"--second-node-address", node2.Address,
				)
			})

			services, err := instance.GetService(serviceName)
			if err != nil {
				t.Fatalf("go get Rust multi-node service: %v", err)
			}
			assertAddresses := func(label string, got []*registry.Service, want ...string) {
				t.Helper()
				addresses := map[string]bool{}
				for _, service := range got {
					for _, node := range service.Nodes {
						addresses[node.Address] = true
					}
				}
				if len(addresses) != len(want) {
					t.Fatalf("%s saw %#v, want %#v", label, addresses, want)
				}
				for _, address := range want {
					if !addresses[address] {
						t.Fatalf("%s saw %#v, want %#v", label, addresses, want)
					}
				}
			}
			assertAddresses("Go", services, node1.Address, node2.Address)

			goMulti := &registry.Service{
				Name:    serviceName + "-go",
				Version: "v1",
				Nodes: []*registry.Node{
					{Id: serviceName + "-go-1", Address: "127.0.0.1:19411"},
					{Id: serviceName + "-go-2", Address: "127.0.0.1:19412"},
				},
			}
			if err := instance.Register(goMulti, registry.RegisterTTL(30*time.Second)); err != nil {
				t.Fatalf("go register multi-node: %v", err)
			}
			t.Cleanup(func() { _ = instance.Deregister(goMulti) })
			raw := runHelper(t,
				"registry-get-all",
				"--registry", name,
				"--address", address,
				"--service", goMulti.Name,
			)
			var found []*registry.Service
			if err := json.Unmarshal([]byte(raw), &found); err != nil {
				t.Fatalf("decode Rust multi-node result: %v\n%s", err, raw)
			}
			assertAddresses(
				"Rust",
				found,
				goMulti.Nodes[0].Address,
				goMulti.Nodes[1].Address,
			)
		})
	}

	t.Run("ListServices", func(t *testing.T) {
		serviceName := fmt.Sprintf("list-%s-%d", name, time.Now().UnixNano())
		service := &registry.Service{
			Name:      serviceName,
			Version:   "v1",
			Endpoints: []*registry.Endpoint{{Name: serviceName + ".Ping"}},
			Nodes: []*registry.Node{{
				Id:      serviceName + "-1",
				Address: "127.0.0.1:19501",
			}},
		}
		if err := instance.Register(service, registry.RegisterTTL(30*time.Second)); err != nil {
			t.Fatalf("go register list service: %v", err)
		}
		t.Cleanup(func() { _ = instance.Deregister(service) })

		goServices, err := instance.ListServices()
		if err != nil {
			t.Fatalf("go list services: %v", err)
		}
		raw := runHelper(t,
			"registry-list",
			"--registry", name,
			"--address", address,
		)
		var rustServices []*registry.Service
		if err := json.Unmarshal([]byte(raw), &rustServices); err != nil {
			t.Fatalf("decode Rust service list: %v\n%s", err, raw)
		}
		find := func(services []*registry.Service) *registry.Service {
			for _, service := range services {
				if service != nil && service.Name == serviceName {
					return service
				}
			}
			return nil
		}
		goEntry := find(goServices)
		rustEntry := find(rustServices)
		if goEntry == nil || rustEntry == nil {
			t.Fatalf("service %s missing from lists: go=%#v rust=%#v", serviceName, goServices, rustServices)
		}
		if name == "consul" {
			if len(goEntry.Nodes) != 0 || len(goEntry.Endpoints) != 0 || goEntry.Version != "" {
				t.Fatalf("Go Consul ListServices returned full service: %#v", goEntry)
			}
			if len(rustEntry.Nodes) != 0 || len(rustEntry.Endpoints) != 0 || rustEntry.Version != "" {
				t.Fatalf("Rust Consul ListServices returned full service: %#v", rustEntry)
			}
		} else if name == "nats" {
			if len(goEntry.Nodes) != 0 || len(goEntry.Endpoints) != 0 {
				t.Fatalf("Go NATS ListServices returned full service: %#v", goEntry)
			}
			if len(rustEntry.Nodes) != 0 || len(rustEntry.Endpoints) != 0 {
				t.Fatalf("Rust NATS ListServices returned full service: %#v", rustEntry)
			}
			if goEntry.Version != rustEntry.Version {
				t.Fatalf("NATS ListServices versions differ: go=%q rust=%q", goEntry.Version, rustEntry.Version)
			}
		} else if len(goEntry.Nodes) == 0 || len(rustEntry.Nodes) == 0 {
			t.Fatalf("etcd ListServices lost nodes: go=%#v rust=%#v", goEntry, rustEntry)
		}
	})

	t.Run("MultiVersion", func(t *testing.T) {
		serviceName := fmt.Sprintf("multi-%s-%d", name, time.Now().UnixNano())
		v1 := &registry.Service{
			Name:      serviceName,
			Version:   "v1",
			Endpoints: []*registry.Endpoint{{Name: serviceName + ".V1"}},
			Nodes: []*registry.Node{{
				Id:       fmt.Sprintf("%s-v1-%d", serviceName, time.Now().UnixNano()),
				Address:  "127.0.0.1:19201",
				Metadata: map[string]string{"version": "v1"},
			}},
		}
		v2 := &registry.Service{
			Name:      serviceName,
			Version:   "v2",
			Endpoints: []*registry.Endpoint{{Name: serviceName + ".V2"}},
			Nodes: []*registry.Node{{
				Id:       fmt.Sprintf("%s-v2-%d", serviceName, time.Now().UnixNano()),
				Address:  "127.0.0.1:19202",
				Metadata: map[string]string{"version": "v2"},
			}},
		}
		if err := instance.Register(v1, registry.RegisterTTL(30*time.Second)); err != nil {
			t.Fatalf("go register v1: %v", err)
		}
		t.Cleanup(func() { _ = instance.Deregister(v1) })
		if err := instance.Register(v2, registry.RegisterTTL(30*time.Second)); err != nil {
			t.Fatalf("go register v2: %v", err)
		}
		t.Cleanup(func() { _ = instance.Deregister(v2) })

		services, err := instance.GetService(serviceName)
		if err != nil {
			t.Fatalf("go get multi-version service: %v", err)
		}
		if len(services) < 2 {
			t.Fatalf("go did not see both versions: %#v", services)
		}

		raw := runHelper(t,
			"registry-get",
			"--registry", name,
			"--address", address,
			"--service", serviceName,
		)
		var found registry.Service
		if err := json.Unmarshal([]byte(raw), &found); err != nil {
			t.Fatalf("decode Rust multi-version result: %v\n%s", err, raw)
		}
		if len(found.Nodes) != 1 {
			t.Fatalf("v0.1 get_service must select one version, got %#v", found)
		}
		wantAddress, ok := map[string]string{
			"v1": "127.0.0.1:19201",
			"v2": "127.0.0.1:19202",
		}[found.Version]
		if !ok || found.Nodes[0].Address != wantAddress {
			t.Fatalf("Rust mixed versions instead of selecting one: %#v", found)
		}

		raw = runHelper(t,
			"registry-get-all",
			"--registry", name,
			"--address", address,
			"--service", serviceName,
		)
		var versions []registry.Service
		if err := json.Unmarshal([]byte(raw), &versions); err != nil {
			t.Fatalf("decode Rust all-versions result: %v\n%s", err, raw)
		}
		if len(versions) < 2 {
			t.Fatalf("Rust did not see both versions: %#v", versions)
		}
		seen := map[string]string{}
		for _, service := range versions {
			if len(service.Nodes) != 1 {
				t.Fatalf("unexpected nodes in version %q: %#v", service.Version, service)
			}
			seen[service.Version] = service.Nodes[0].Address
		}
		if seen["v1"] != "127.0.0.1:19201" || seen["v2"] != "127.0.0.1:19202" {
			t.Fatalf("Rust versions were not preserved: %#v", seen)
		}
	})

	t.Run("WatchMultiVersion", func(t *testing.T) {
		serviceName := fmt.Sprintf("watch-%s-%d", name, time.Now().UnixNano())
		process := startHelper(t,
			"registry-watch",
			"--registry", name,
			"--address", address,
			"--service", serviceName,
			"--count", "3",
		)
		process.line(t, "READY")

		v1 := &registry.Service{
			Name:    serviceName,
			Version: "v1",
			Nodes: []*registry.Node{{
				Id:      fmt.Sprintf("%s-v1-%d", serviceName, time.Now().UnixNano()),
				Address: "127.0.0.1:19301",
			}},
		}
		v2 := &registry.Service{
			Name:    serviceName,
			Version: "v2",
			Nodes: []*registry.Node{{
				Id:      fmt.Sprintf("%s-v2-%d", serviceName, time.Now().UnixNano()),
				Address: "127.0.0.1:19302",
			}},
		}
		if err := instance.Register(v1, registry.RegisterTTL(30*time.Second)); err != nil {
			t.Fatalf("go register watch v1: %v", err)
		}
		t.Cleanup(func() { _ = instance.Deregister(v1) })
		if err := instance.Register(v2, registry.RegisterTTL(30*time.Second)); err != nil {
			t.Fatalf("go register watch v2: %v", err)
		}
		t.Cleanup(func() { _ = instance.Deregister(v2) })

		parseEvent := func(line string) rustRegistryEvent {
			var event rustRegistryEvent
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "EVENT:")), &event); err != nil {
				t.Fatalf("decode Rust registry event: %v\n%s", err, line)
			}
			return event
		}
		created := map[string]bool{}
		for range 2 {
			event := parseEvent(process.line(t, "EVENT:"))
			if event.Type != 0 {
				t.Fatalf("expected create event, got %#v", event)
			}
			created[event.Service.Version] = true
		}
		if !created["v1"] || !created["v2"] {
			t.Fatalf("Rust watcher did not create all versions: %#v", created)
		}

		if err := instance.Deregister(v2); err != nil {
			t.Fatalf("go deregister watch v2: %v", err)
		}
		deleted := parseEvent(process.line(t, "EVENT:"))
		if deleted.Type != 2 || deleted.Service.Version != "v2" {
			t.Fatalf("expected delete event for v2, got %#v", deleted)
		}
	})

	if name == "nats" {
		t.Run("GoWatchRustEvents", func(t *testing.T) {
			serviceName := fmt.Sprintf("watch-rust-%s-%d", name, time.Now().UnixNano())
			watcher, err := instance.Watch(registry.WatchService(serviceName))
			if err != nil {
				t.Fatalf("go watch: %v", err)
			}
			t.Cleanup(watcher.Stop)
			events := make(chan *registry.Result, 4)
			go func() {
				for {
					event, err := watcher.Next()
					if err != nil {
						return
					}
					events <- event
				}
			}()

			nodeId := fmt.Sprintf("%s-node", serviceName)
			process := startHelper(t,
				"registry-register",
				"--registry", name,
				"--address", address,
				"--service", serviceName,
				"--node-id", nodeId,
				"--node-address", "127.0.0.1:19351",
				"--hold",
			)
			process.line(t, "OK")
			process.line(t, "READY")

			select {
			case event := <-events:
				if event.Action != "create" || event.Service == nil || event.Service.Name != serviceName {
					t.Fatalf("go watcher create event: %#v", event)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for Rust create event")
			}

			runHelper(t,
				"registry-deregister",
				"--registry", name,
				"--address", address,
				"--service", serviceName,
				"--node-id", nodeId,
				"--node-address", "127.0.0.1:19351",
			)
			select {
			case event := <-events:
				if event.Action != "delete" || event.Service == nil || event.Service.Name != serviceName {
					t.Fatalf("go watcher delete event: %#v", event)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for Rust delete event")
			}
		})
	}

	if name == "consul" {
		t.Run("WatchAll", func(t *testing.T) {
			serviceName := fmt.Sprintf("watch-all-%s-%d", name, time.Now().UnixNano())
			process := startHelper(t,
				"registry-watch",
				"--registry", name,
				"--address", address,
				"--count", "64",
			)
			process.line(t, "READY")

			v1 := &registry.Service{
				Name:    serviceName,
				Version: "v1",
				Nodes: []*registry.Node{{
					Id:      fmt.Sprintf("%s-v1-%d", serviceName, time.Now().UnixNano()),
					Address: "127.0.0.1:19401",
				}},
			}
			v2 := &registry.Service{
				Name:    serviceName,
				Version: "v2",
				Nodes: []*registry.Node{{
					Id:      fmt.Sprintf("%s-v2-%d", serviceName, time.Now().UnixNano()),
					Address: "127.0.0.1:19402",
				}},
			}
			if err := instance.Register(v1, registry.RegisterTTL(30*time.Second)); err != nil {
				t.Fatalf("go register watch-all v1: %v", err)
			}
			t.Cleanup(func() { _ = instance.Deregister(v1) })
			if err := instance.Register(v2, registry.RegisterTTL(30*time.Second)); err != nil {
				t.Fatalf("go register watch-all v2: %v", err)
			}
			t.Cleanup(func() { _ = instance.Deregister(v2) })

			parseEvent := func() rustRegistryEvent {
				line := process.line(t, "EVENT:")
				var event rustRegistryEvent
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "EVENT:")), &event); err != nil {
					t.Fatalf("decode Rust watch-all event: %v\n%s", err, line)
				}
				return event
			}

			catalogAdded := false
			created := map[string]bool{}
			for !catalogAdded || len(created) < 2 {
				event := parseEvent()
				if event.Service.Name != serviceName || event.Type != 0 {
					continue
				}
				if event.Service.Version == "" {
					catalogAdded = true
					continue
				}
				created[event.Service.Version] = true
			}
			if !created["v1"] || !created["v2"] {
				t.Fatalf("Rust watch-all missed service versions: %#v", created)
			}

			if err := instance.Deregister(v2); err != nil {
				t.Fatalf("go deregister watch-all v2: %v", err)
			}
			for {
				deleted := parseEvent()
				if deleted.Type == 2 && deleted.Service.Name == serviceName && deleted.Service.Version == "v2" {
					break
				}
			}
		})
	}
}

func TestConsulRegistryCrossLanguage(t *testing.T) {
	testRegistryCrossLanguage(t, "consul", env("MICRO_CONSUL_URL", "http://127.0.0.1:8500"))
}

func TestEtcdRegistryCrossLanguage(t *testing.T) {
	testRegistryCrossLanguage(t, "etcd", env("MICRO_ETCD_URL", "http://127.0.0.1:2379"))
}

func TestNATSRegistryCrossLanguage(t *testing.T) {
	testRegistryCrossLanguage(t, "nats", env("MICRO_NATS_URL", "nats://127.0.0.1:4222"))
}
