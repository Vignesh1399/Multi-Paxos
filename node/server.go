package main

import (
	"context"
	"encoding/json"
	"fmt"
	"paxos/myinterface"
	"paxos/proto"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Server struct {
	proto.UnimplementedPaxosServer // Embedding for forward compatibility

	mu             sync.Mutex
	store          myinterface.Store
	processID      int32
	sequenceNumber atomic.Int32
	peers          []string
	peerClients    map[string]proto.PaxosClient
}

func NewServer(processID int32, store myinterface.Store, peers []string) (*Server, error) {
	s := &Server{
		processID:   processID,
		store:       store,
		peers:       peers,
		peerClients: make(map[string]proto.PaxosClient),
	}
	for _, peerAddress := range peers {
		conn, err := grpc.NewClient(peerAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, fmt.Errorf("failed to connect to peer %s: %w", peerAddress, err)
		}
		s.peerClients[peerAddress] = proto.NewPaxosClient(conn)
	}

	return s, nil
}

func (s *Server) ClientRequest(ctx context.Context, req *proto.Value) (*proto.ClientResponse, error) {
	const prepareTimeout = 2 * time.Second

	for i := 1; ; i++ {
		select {
		case <-ctx.Done():
			return &proto.ClientResponse{Committed: false}, fmt.Errorf("client request cancelled after %d attempts: %w", i-1, ctx.Err())
		default:
		}

		s.sequenceNumber.Add(1)
		ballotNum := &proto.BallotNum{
			SequenceNumber: s.sequenceNumber.Load(),
			ProcessId:      s.processID,
		}

		prepareReq := &proto.PrepareRequest{
			BallotNumber: ballotNum,
			Val:          req,
		}

		var promiseCount atomic.Int32
		var wg sync.WaitGroup
		prepareCtx, cancel := context.WithTimeout(ctx, prepareTimeout)
		defer cancel()

		for addr, client := range s.peerClients {
			addr, client := addr, client // Capture loop variables for the goroutine.
			wg.Go(func() {
				resp, err := client.Prepare(prepareCtx, prepareReq)
				if err != nil {
					// It's good practice to log errors.
					fmt.Printf("Error receiving promise from %s: %v\n", addr, err)
					return
				}
				if resp != nil && resp.Ack != nil {
					promiseCount.Add(1)
				}
			})
		}
		wg.Wait() // Wait for all prepare calls to finish.
		if promiseCount.Load() > int32(len(s.peers)/2) {
			fmt.Println("Got majority of promises. Ready to proceed to Accept phase.")
			cancel()
			return &proto.ClientResponse{Committed: true}, nil
		}
		fmt.Printf("Failed to get majority of promises on attempt %d (got %d). Retrying...\n", i, promiseCount.Load())
		cancel()
	}
}

func (s *Server) Prepare(ctx context.Context, req *proto.PrepareRequest) (*proto.PromiseResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	maxBallotStr, _ := s.store.GetKey(ctx, "max_ballot")
	acceptNumStr, _ := s.store.GetKey(ctx, "accept_num")
	acceptValStr, _ := s.store.GetKey(ctx, "accept_val")
	var maxBallot proto.BallotNum
	if maxBallotStr != "" {
		json.Unmarshal([]byte(maxBallotStr), &maxBallot)
	}

	if req.BallotNumber.SequenceNumber > maxBallot.SequenceNumber ||
		(req.BallotNumber.SequenceNumber == maxBallot.SequenceNumber && req.BallotNumber.ProcessId > maxBallot.ProcessId) {
		newMaxBallotBytes, _ := json.Marshal(req.BallotNumber)
		s.store.StoreKey(ctx, "max_ballot", string(newMaxBallotBytes))

		var acceptNum proto.BallotNum
		if acceptNumStr != "" {
			json.Unmarshal([]byte(acceptNumStr), &acceptNum)
		}
		return &proto.PromiseResponse{
			Ack: &proto.Ack{
				BallotNumber: req.BallotNumber,
				AcceptNumber: &acceptNum,
				AcceptValue:  &proto.Value{Value: acceptValStr},
			},
		}, nil
	}

	return nil, fmt.Errorf("ballot number %v is not higher than current ballot %v", req.BallotNumber, &maxBallot)

}
