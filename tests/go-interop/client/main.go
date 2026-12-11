// Go client used to call a Rust `rust-micro` service and prove the reverse
// direction of the interop contract.
//
// Run:  go run ./client greeter Greeter.Hello '{"name":"rust"}'
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"

	micro "go-micro.dev/v5"
)

type HelloRequest struct {
	Name string `json:"name"`
}

type HelloResponse struct {
	Greeting string `json:"greeting"`
}

func main() {
	if len(os.Args) < 4 {
		log.Fatal("usage: client <service> <endpoint> <json>")
	}
	service, endpoint, payload := os.Args[1], os.Args[2], os.Args[3]

	request := &HelloRequest{}
	if err := json.Unmarshal([]byte(payload), request); err != nil {
		log.Fatalf("invalid payload: %v", err)
	}

	client := micro.NewService(micro.Name("go-interop-client")).Client()
	response := &HelloResponse{}
	callRequest := client.NewRequest(service, endpoint, request)
	if err := client.Call(context.Background(), callRequest, response); err != nil {
		log.Fatalf("call failed: %v", err)
	}

	fmt.Printf("greeting=%s\n", response.Greeting)
}
