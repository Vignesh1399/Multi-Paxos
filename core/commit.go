package core

import (
	"context"
	"fmt"
	"log"

	pb "paxos/proto"
	"paxos/utils"

	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *PaxosServer) Commit(ctx context.Context, request *pb.CommitRequest) (*emptypb.Empty, error) {
	s.ResetElectionTimer()
	s.Mu.Lock()
	defer s.Mu.Unlock()

	seq := request.GetSequenceNumber()
	msg := request.GetMessage()

	if seq <= s.LastExecSeq {
		log.Println("Ignore already execute request, sequence number", seq)
		return &emptypb.Empty{}, nil
	}

	log.Println("Received commit for sequence number", seq)
	log.Println("Storing in buffer")
	s.Pending[seq] = msg

	for {
		nextSeq := s.LastExecSeq + 1
		msgToExecute, ok := s.Pending[nextSeq]
		if !ok {
			break
		}
		err := s.executeTransaction(ctx, nextSeq, msgToExecute)
		if err != nil {
			log.Println("Failed to execute transaction:", "sequence number", seq, "error", err)
			return nil, fmt.Errorf("failed to execute transaction: %v", err)
		}
		delete(s.Pending, nextSeq)
		s.LastExecSeq = nextSeq
	}
	return &emptypb.Empty{}, nil
}

func (s *PaxosServer) executeTransaction(ctx context.Context, seq int64, msg *pb.ClientRequest) error {
	pipe := s.RedisClient.TxPipeline()
	pipe.Set(ctx, fmt.Sprintf("id_%s_timestamp_%d", msg.GetClientId(), msg.GetTimestamp()), "1", 0)
	pipe.SetNX(ctx, msg.GetTransaction().GetFromClientId(), 10, 0)
	pipe.SetNX(ctx, msg.GetTransaction().GetToClientId(), 10, 0)
	pipe.IncrBy(ctx, msg.GetTransaction().GetFromClientId(), -int64(msg.GetTransaction().GetAmount()))
	pipe.IncrBy(ctx, msg.GetTransaction().GetToClientId(), int64(msg.GetTransaction().GetAmount()))
	pipe.Set(ctx, "last_seq", seq, 0)
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("failed to execute transaction: %v", err)
	}
	return nil
}

func (s *PaxosServer) sendCommit(ctx context.Context, peer string, request *pb.CommitRequest) {
	conn, err := utils.Connect(peer)
	if err != nil {
		log.Printf("[Node: %s] Cannot connect to send commit to %s: %v\n", s.NodeId, peer, err)
		return
	}
	defer conn.Close()

	client := pb.NewPaxosClient(conn)
	_, err = client.Commit(ctx, request)
	if err != nil {
		log.Printf("[Node: %s] Error sending commit to %s: %v\n", s.NodeId, peer, err)
	}
}
