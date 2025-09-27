package core

import (
	"context"
	"fmt"
	"log"
	pb "paxos/proto"
)

func (s *PaxosServer) Request(ctx context.Context, request *pb.ClientRequest) (*pb.ClientReply, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()

	if !s.IsLeader {
		return &pb.ClientReply{
			Result: false,
		}, fmt.Errorf("%s node is not the leader", s.NodeId)
	}
	s.AcceptedSequenceNumber++
	currentSequence := s.AcceptedSequenceNumber
	log.Printf("%s Leader received request, assigning seq %d\n", s.NodeId, currentSequence)
	acceptReq := &pb.AcceptRequest{
		BallotNumber:   s.currentBallot,
		SequenceNumber: currentSequence,
		Message:        request,
	}
	quorum := len(s.peers)/2 + 1
	responses := make(chan *pb.Accepted, len(s.peers))
	for _, peerAddr := range s.peers {
		go func(peer string) {
			accepted, err := s.sendAccept(ctx, peer, acceptReq)
			if err != nil {
				log.Printf("[Node: %s] Error sending Accept to %s: %v\n", s.NodeId, peer, err)
				responses <- nil
				return
			}
			responses <- accepted
		}(peerAddr)
	}
	var acceptedCount int
	for i := 0; i < len(s.peers); i++ {
		resp := <-responses
		if resp != nil {
			acceptedCount++
		}
	}
	success := acceptedCount >= quorum
	if success {
		log.Printf("[Node: %s] Quorum reached for seq %d (%d/%d votes)\n", s.NodeId, currentSequence, acceptedCount, len(s.peers))
		commitReq := &pb.CommitRequest{
			BallotNumber:   s.currentBallot,
			SequenceNumber: currentSequence,
			Message:        request,
		}
		for _, peerAddr := range s.peers {
			go s.sendCommit(context.Background(), peerAddr, commitReq)
		}
	} else {
		log.Printf("[Node: %s] Quorum FAILED for seq %d (%d/%d votes)\n", s.NodeId, currentSequence, acceptedCount, len(s.peers))
	}
	return &pb.ClientReply{
		BallotNumber: s.currentBallot,
		Timestamp:    request.GetTimestamp(),
		ClientId:     request.GetClientId(),
		Result:       success,
	}, nil
}
