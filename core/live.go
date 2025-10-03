package core

import (
	"context"
	"log"
	pb "paxos/proto"

	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *PaxosServer) KillRessurrect(ctx context.Context, request *pb.KillRessurrectRequest) (*emptypb.Empty, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if request.GetIsAlive() {
		log.Printf("[Node: %s] Ressurecting node\n", s.NodeId)
		s.State = Follower
		s.ResetElectionTimer()
	} else {
		log.Printf("[Node: %s] Killing node\n", s.NodeId)
		s.State = Dead
		s.ElectionTimer.Stop()
	}
	return &emptypb.Empty{}, nil
}
