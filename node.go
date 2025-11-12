package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	pb "github.com/SWLC0099/assignment4/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type State int

const (
	RELEASED State = iota
	WANTED
	HELD
)

type Node struct {
	pb.UnimplementedRicartServiceServer

	id       string
	port     int
	peers    map[string]string
	clients  map[string]pb.RicartServiceClient

	mu       sync.Mutex
	clock    int64
	state    State
	reqStamp int64
	deferred map[string]bool
	cond     *sync.Cond
}

func NewNode(id string, port int, peers map[string]string) *Node {
	n := &Node{
		id:       id,
		port:     port,
		peers:    peers,
		clients:  make(map[string]pb.RicartServiceClient),
		deferred: make(map[string]bool),
		state:    RELEASED,
	}
	n.cond = sync.NewCond(&n.mu)
	return n
}

func (n *Node) StartServer() error {
	addr := fmt.Sprintf(":%d", n.port)
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	grpcServer := grpc.NewServer()
	pb.RegisterRicartServiceServer(grpcServer, n)
	log.Printf("[%s] gRPC server listening on %s\n", n.id, addr)
	return grpcServer.Serve(lis)
}

func (n *Node) ConnectToPeers() error {
	for pid, addr := range n.peers {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		conn, err := grpc.DialContext(ctx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
		cancel()
		if err != nil {
			log.Printf("[%s] dial %s at %s err: %v", n.id, pid, addr, err)
			continue
		}
		n.clients[pid] = pb.NewRicartServiceClient(conn)
		log.Printf("[%s] connected to peer %s (%s)\n", n.id, pid, addr)
	}
	return nil
}

// RequestAccess is the gRPC RPC called by peers when they request access.
func (n *Node) RequestAccess(ctx context.Context, req *pb.RequestMsg) (*pb.ReplyMsg, error) {
	n.mu.Lock()
	// update clock
	if req.Timestamp > n.clock {
		n.clock = req.Timestamp
	}
	n.clock++
	shouldDefer := false
	if n.state == HELD {
		shouldDefer = true
	} else if n.state == WANTED {
		// if my request has priority (smaller ts, or equal ts and smaller id), defer
		if n.reqStamp < req.Timestamp || (n.reqStamp == req.Timestamp && n.id < req.NodeId) {
			shouldDefer = true
		}
	}

	if shouldDefer {
		log.Printf("[%s] Deferring reply to %s (reqTs=%d). state=%v myReqTs=%d\n", n.id, req.NodeId, req.Timestamp, n.state, n.reqStamp)
		n.deferred[req.NodeId] = true
		for n.deferred[req.NodeId] {
			n.cond.Wait()
		}
		n.mu.Unlock()
		log.Printf("[%s] Now replying to %s\n", n.id, req.NodeId)
		return &pb.ReplyMsg{Ok: true}, nil
	}
	n.mu.Unlock()
	log.Printf("[%s] Immediately replying OK to %s\n", n.id, req.NodeId)
	return &pb.ReplyMsg{Ok: true}, nil
}

func (n *Node) RequestCriticalSection() error {
	// Prepare request
	n.mu.Lock()
	n.clock++
	n.reqStamp = n.clock
	n.state = WANTED
	n.mu.Unlock()

	log.Printf("[%s] Broadcasting Request ts=%d to peers\n", n.id, n.reqStamp)

	var wg sync.WaitGroup
	errCh := make(chan error, len(n.clients))

	for pid, client := range n.clients {
		wg.Add(1)
		go func(pid string, c pb.RicartServiceClient) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := c.RequestAccess(ctx, &pb.RequestMsg{Timestamp: n.reqStamp, NodeId: n.id})
			if err != nil {
				log.Printf("[%s] RequestAccess to %s error: %v\n", n.id, pid, err)
				errCh <- err
				return
			}
			errCh <- nil
		}(pid, client)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}

	// Got all replies, enter critical sectioon
	n.mu.Lock()
	n.state = HELD
	n.mu.Unlock()

	log.Printf("[%s] ENTERING CRITICAL SECTION (ts=%d)\n", n.id, n.reqStamp)
	// Emulate critical work
	time.Sleep(800 * time.Millisecond)
	log.Printf("[%s] EXITING CRITICAL SECTION (ts=%d)\n", n.id, n.reqStamp)

	// on exit: release and wake deferred
	n.mu.Lock()
	n.state = RELEASED
	// record deferred peers so we can allow their handlers to continue
	for pid := range n.deferred {
		// set deferred[pid] = false -> handlers waiting will stop waiting when we Broadcast
		n.deferred[pid] = false
	}
	n.clock++
	n.mu.Unlock()

	// wake up any waiting RequestAccess handlers
	n.mu.Lock()
	n.cond.Broadcast()
	n.mu.Unlock()

	return nil
}
