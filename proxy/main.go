package main

import (
	"log"

	"snix/proxy/handler"
	"snix/proxy/listener"
	"snix/proxy/registry"
)

func main() {
	reg := registry.New()

	// TODO: hardcoded for the baseline — replace with real config /
	// Docker-discovered backends later.
	reg.Add("backend-1", "localhost:9001")
	reg.Add("backend-2", "localhost:9002")

	h := handler.New(reg)
	l := listener.New(":8080", h)

	log.Fatal(l.Serve())
}
