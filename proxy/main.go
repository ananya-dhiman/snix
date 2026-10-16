package main

import (
	"flag"
	"fmt"
	"log"

	"snix/proxy/backendinfo"
	"snix/proxy/handler"
	"snix/proxy/healthcheck"
	"snix/proxy/listener"
	"snix/proxy/registry"
)

const banner = "\033[92m" +
	` ████  █   █  █████  █   █` + "\n" +
	`█      ██  █    █    █   █` + "\n" +
	`█      █ █ █    █     █ █` + "\n" +
	` ███   █  ██    █      █` + "\n" +
	`    █  █   █    █     █ █` + "\n" +
	`    █  █   █    █    █   █` + "\n" +
	`████   █   █  █████  █   █` + "\n" +
	"\033[0m"

func main() {
	addr := flag.String("listen", ":8090", "proxy listen address")
	flag.Parse()

	reg := registry.New()

	// TODO: hardcoded for the baseline — replace with real config /
	// Docker-discovered backends later.
	reg.Add("backend-1", "localhost:9001")
	reg.Add("backend-2", "localhost:9002")

	info := backendinfo.New()
	hc := healthcheck.New(reg)
	h := handler.New(reg, info, hc)
	l := listener.New(*addr, h, info, hc)

	fmt.Print(banner)
	log.Fatal(l.Serve())
}
