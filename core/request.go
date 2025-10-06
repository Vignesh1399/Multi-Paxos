package core

import (
	"context"
	"fmt"
	"log"
	pb "paxos/proto"
)

func (s *PaxosServer) Request(ctx context.Context, request *pb.ClientRequest) (*pb.ClientReply, error) {
	s.Mu.Lock()
	if IsDead(s.State) {
		s.Mu.Unlock()
		return &pb.ClientReply{
			Result: false,
		}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
	}
	if s.State == Starting {
		s.startElection()
		s.ResetElectionTimer()
		// s.Mu.Unlock()
		// return &pb.ClientReply{
		// 	Result: false,
		// }, fmt.Errorf("%s node is starting election", s.NodeId)
	}
	if s.State != Leader {
		ballot := s.CurrentBallot
		nodeId := s.NodeId
		s.Mu.Unlock()
		return &pb.ClientReply{
			Result:       false,
			BallotNumber: ballot,
		}, fmt.Errorf("%s node is not the leader", nodeId)
	}

	requestStr := fmt.Sprintf("%+v", request)
	s.Log = append(s.Log, requestStr)
	s.Mu.Unlock()

	s.HighAcceptedSequenceNumber++
	currentSequence := s.HighAcceptedSequenceNumber
	log.Printf("%s Leader received request, assigning seq %d\n", s.NodeId, currentSequence)
	acceptReq := &pb.AcceptRequest{
		BallotNumber:   s.CurrentBallot,
		SequenceNumber: currentSequence,
		Message:        request,
	}
	quorum := len(s.Peers)/2 + 1
	acceptedCount := s.BroadcastAcceptAndWaitForVotes(ctx, acceptReq)
	success := acceptedCount >= quorum
	if success {
		log.Printf("[Node: %s] Quorum reached for seq %d (%d/%d votes)\n", s.NodeId, currentSequence, acceptedCount, len(s.Peers))
		s.RequestState[currentSequence] = Accepted
		commitReq := &pb.CommitRequest{
			BallotNumber:   s.CurrentBallot,
			SequenceNumber: currentSequence,
			Message:        request,
		}

		for _, peerAddr := range s.Peers {
			go s.sendCommit(context.Background(), peerAddr, commitReq)
		}

	} else {
		log.Printf("[Node: %s] Quorum FAILED for seq %d (%d/%d votes)\n", s.NodeId, currentSequence, acceptedCount, len(s.Peers))
		s.BecomeFollower()
		return &pb.ClientReply{
			BallotNumber: s.CurrentBallot,
			Result:       false,
		}, fmt.Errorf("%s Accept Quorum failed for Node", s.NodeId)
	}
	return &pb.ClientReply{
		BallotNumber: s.CurrentBallot,
		Timestamp:    request.GetTimestamp(),
		ClientId:     request.GetClientId(),
		Result:       success,
	}, nil
}
