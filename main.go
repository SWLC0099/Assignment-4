package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io/ioutil"
	"log"
	"os"
	"time"
)

func main() {
	var id string
	var port int
	var peersFile string
	flag.StringVar(&id, "id", "", "unique node id (e.g. node1)")
	flag.IntVar(&port, "port", 50051, "grpc server port")
	flag.StringVar(&peersFile, "peers", "peers.json", "peers json file")
	flag.Parse()

	if id == "" {
		fmt.Println("usage: go run . -id node1 -port 50051 -peers peers.json")
		os.Exit(1)
	}

	peersData, err := ioutil.ReadFile(peersFile)
	if err != nil {
		log.Fatal("read peers:", err)
	}
	var peers map[string]string
	if err := json.Unmarshal(peersData, &peers); err != nil {
		log.Fatal("parse peers:", err)
	}

	// remove self from peers map
	delete(peers, id)

	n := NewNode(id, port, peers)

	// start server
	go func() {
		if err := n.StartServer(); err != nil {
			log.Fatalf("server error: %v", err)
		}
	}()

	// short sleep so servers start around same time
	time.Sleep(300 * time.Millisecond)

	if err := n.ConnectToPeers(); err != nil {
		log.Fatalf("connect peers: %v", err)
	}

	// Logs 5 times for demo purpose
	for i := 0; i < 5; i++ {
		time.Sleep(2 * time.Second)
		go func(iter int) {
			log.Printf("[%s] Requesting CS (iter=%d)\n", id, iter)
			if err := n.RequestCriticalSection(); err != nil {
				log.Printf("[%s] RequestCriticalSection err: %v", id, err)
			}
		}(i)
	}

	// keep running but without logging
	select {}
}
