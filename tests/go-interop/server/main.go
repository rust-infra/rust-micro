// Go service used to prove wire compatibility with the Rust implementation.
//
// Run:  go run ./server
// It registers `greeter` on mDNS over the HTTP transport, exposing
// Greeter.Hello and Greeter.Echo, exactly as the Rust examples do.
package main

import (
	"context"
	"fmt"
	"log"

	micro "go-micro.dev/v5"
	"go-micro.dev/v5/metadata"
	"go-micro.dev/v5/registry"
)

type HelloRequest struct {
	Name string `json:"name"`
}

type HelloResponse struct {
	Greeting string `json:"greeting"`
	TraceID  string `json:"trace_id"`
}

type Greeter struct{}

func (g *Greeter) Hello(ctx context.Context, req *HelloRequest, rsp *HelloResponse) error {
	rsp.Greeting = fmt.Sprintf("hello %s from go", req.Name)
	rsp.TraceID, _ = metadata.Get(ctx, "Micro-Id")
	return nil
}

func (g *Greeter) Echo(ctx context.Context, req *HelloRequest, rsp *HelloResponse) error {
	rsp.Greeting = req.Name
	return nil
}

func main() {
	service := micro.NewService(
		micro.Name("greeter"),
		micro.Version("1.0.0"),
		micro.Registry(registry.NewRegistry()),
	)
	service.Init()

	if err := micro.RegisterHandler(service.Server(), &Greeter{}); err != nil {
		log.Fatal(err)
	}
	if err := service.Run(); err != nil {
		log.Fatal(err)
	}
}
