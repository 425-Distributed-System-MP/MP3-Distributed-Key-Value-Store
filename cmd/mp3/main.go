package main

import (
	"os"

	"MP3-Distributed-Key-Value-Store/mp2/logging"
	"MP3-Distributed-Key-Value-Store/mp2/node"
)

func main() {
	// The port comes from MACHINE_PORT in .env; a command-line argument overrides it.
	opts := node.Options{}
	if len(os.Args) > 1 {
		opts.Port = os.Args[1]
	}

	n, err := node.Start(opts)
	if err != nil {
		logging.Fatal("%v", err)
	}

	// The CLI ends on :q or end of input; the node keeps running until killed.
	go node.RunCLI(n.Commands())

	select {}
}
