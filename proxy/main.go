package main

import (
	"flag"
	"log"

	"snix/proxy/backendinfo"
	"snix/proxy/handler"
	"snix/proxy/listener"
	"snix/proxy/registry"
)

func main() {
	addr := flag.String("listen", ":8090", "proxy listen address")
	flag.Parse()

	reg := registry.New()

	// TODO: hardcoded for the baseline — replace with real config /
	// Docker-discovered backends later.
	reg.Add("backend-1", "localhost:9001")
	reg.Add("backend-2", "localhost:9002")

	info := backendinfo.New()
	h := handler.New(reg, info)
	l := listener.New(*addr, h, info)

	log.Fatal(l.Serve())
}
