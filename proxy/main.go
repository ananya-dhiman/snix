package main

import (
	"flag"
	"fmt"
	"log"

	"snix/proxy/backendinfo"
	"snix/proxy/budget"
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
	hedge := flag.Bool("hedge", true, "race a second backend when the primary passes its latency threshold")
	hedgeThreshold := flag.Float64("hedge-threshold", 0, "hedge after this many times a route's expected latency (0 = built-in default)")
	hedgeBudget := flag.Float64("hedge-budget", 0.05, "ceiling on hedges as a share of requests")
	perRoute := flag.Bool("per-route", true, "score latency per (backend, route); false scores one number per backend")
	flag.Parse()

	reg := registry.New()

	// TODO: hardcoded for the baseline — replace with real config /
	// Docker-discovered backends later.
	reg.Add("backend-1", "localhost:9001")
	reg.Add("backend-2", "localhost:9002")

	info := backendinfo.New()
	info.PerRoute = *perRoute
	hc := healthcheck.New(reg)
	h := handler.New(reg, info, hc)
	l := listener.New(*addr, h, info, hc)
	l.Hedge = *hedge
	l.HedgeThreshold = *hedgeThreshold
	l.Budget = budget.New(*hedgeBudget, 10)

	fmt.Print(banner)
	log.Fatal(l.Serve())
}
