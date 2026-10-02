package main

func main() {
	// TODO: a plain HTTP server standing in for a backend, commandable
	// (flags/env/a control endpoint — your call) to:
	//   - inject artificial latency per request
	//   - fail a configurable percentage of requests
	//   - report a load number in a response header (your ORCA-lite format)
	//
	// This is the harness the headline benchmark (round robin vs.
	// backend-reported-load, one backend deliberately degraded) runs
	// against — nothing proves the angle without it.
}
