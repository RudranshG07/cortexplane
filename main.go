package main

import (
	"flag"
	"log"
)

func main() {
	listen := flag.String("listen", ":7070", "address for the other machines")
	port := flag.String("port", "8080", "local port for agents, or for llama-server on a node")
	flag.Parse()

	log.Printf("agents: http://127.0.0.1:%s/v1, nodes: %s", *port, *listen)
}
