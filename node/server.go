package main

import (
	"fmt"
	"paxos/myinterface"
	"paxos/proto"
	"sync"
	"sync/atomic"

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
