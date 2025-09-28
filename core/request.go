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
		BallotNumber:   s.CurrentBallot,
		SequenceNumber: currentSequence,
		Message:        request,
	}
	quorum := (len(s.Peers)+1)/2 + 1
	responses := make(chan *pb.Accepted, len(s.Peers))
	for _, peerAddr := range s.Peers {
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
	var acceptedCount int = 1
	for i := 0; i < len(s.Peers); i++ {
		resp := <-responses
		if resp != nil {
			acceptedCount++
		}
	}
	success := acceptedCount >= quorum
	if success {
		log.Printf("[Node: %s] Quorum reached for seq %d (%d/%d votes)\n", s.NodeId, currentSequence, acceptedCount, len(s.Peers)+1)
		commitReq := &pb.CommitRequest{
			BallotNumber:   s.CurrentBallot,
			SequenceNumber: currentSequence,
			Message:        request,
		}

		go s.Commit(ctx, commitReq)
		for _, peerAddr := range s.Peers {
			go s.sendCommit(context.Background(), peerAddr, commitReq)
		}

	} else {
		log.Printf("[Node: %s] Quorum FAILED for seq %d (%d/%d votes)\n", s.NodeId, currentSequence, acceptedCount, len(s.Peers)+1)
	}
	return &pb.ClientReply{
		BallotNumber: s.CurrentBallot,
		Timestamp:    request.GetTimestamp(),
		ClientId:     request.GetClientId(),
		Result:       success,
	}, nil
}
