package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	pb "paxos/proto"
	"paxos/utils"
	"sync"
	"time"
)

var tp = time.Duration(rand.Intn(100)+350) * time.Millisecond

func RandomElectionTimeout() time.Duration {
	rand.New(rand.NewSource(time.Now().UnixNano()))
	return time.Duration(rand.Intn(300)+300) * time.Millisecond
}

func (s *PaxosServer) ResetElectionTimer() {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if s.ElectionTimer != nil {
		s.ElectionTimer.Stop()
	}
	s.ElectionTimer = time.AfterFunc(RandomElectionTimeout(), func() {
		//s.State = Candidate
		log.Println("Election timeout, starting new election")
		s.handleElectionTimeout()
	})
}

func (s *PaxosServer) handleElectionTimeout() {
	if time.Since(s.LastPrepareReceived) < tp {
		log.Printf("[Node: %s] received a Prepare message recently.\n", s.NodeId)
		s.ResetElectionTimer()
		return
	}

	s.startElection()
}

func (s *PaxosServer) startElection() {
	s.State = Candidate
	log.Printf("[Node: %s] Starting new election.\n", s.NodeId)

	if s.CurrentBallot == nil {
		minBallotKey := "ballot:promised"
		ballotJSON, err := s.RedisClient.Get(context.Background(), minBallotKey).Result()
		// Ballot json str to Ballot object
		var lastBallot *pb.BallotNum
		if err == nil {
			if json.Unmarshal([]byte(ballotJSON), &lastBallot) == nil {
				s.CurrentBallot = lastBallot
			}
		}
	}
	if s.CurrentBallot == nil {
		s.CurrentBallot = &pb.BallotNum{
			BallotSequenceNumber: 1,
			ProcessId:            s.Port,
		}
	}

	s.CurrentBallot.BallotSequenceNumber++
	s.CurrentBallot.ProcessId = s.Port
	prepareRequest := &pb.PrepareRequest{
		BallotNumber: s.CurrentBallot,
	}
	quorum := len(s.Peers)/2 + 1
	var wg sync.WaitGroup
	promises := make(chan *pb.Promise, len(s.Peers))

	localLog, _ := s.GetAcceptLog()
	promises <- &pb.Promise{
		BallotNumber: s.CurrentBallot,
		AcceptLog:    localLog,
	}

	for _, peerAddr := range s.Peers {
		if peerAddr == s.NodeId {
			continue
		}
		wg.Go(func() {
			promise, err := s.sendPrepare(context.Background(), peerAddr, prepareRequest)
			if err != nil {
				log.Printf("[Node: %s] Error sending Prepare to %s: %v\n", s.NodeId, peerAddr, err)
				promises <- nil
				return
			}
			promises <- promise
		})
	}
	wg.Wait()
	close(promises)

	var receivedPromises []*pb.Promise
	for promise := range promises {
		receivedPromises = append(receivedPromises, promise)
	}
	if len(receivedPromises) >= quorum {
		fmt.Printf("[Node: %s] Quorum of promises received.\n", s.NodeId)
		s.BecomeLeader()
	} else {
		log.Printf("[Node: %s] Quorum of promises not received.\n", s.NodeId)
		s.State = Follower
		s.ResetElectionTimer()
	}
}

func (s *PaxosServer) BecomeLeader() {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.State = Leader
	log.Printf("\n[Node: %s] Became Leader with ballot %v\n\n", s.NodeId, s.CurrentBallot)
	go s.startHearBeat()
}

func (s *PaxosServer) HeartBeat(ctx context.Context, request *pb.HeartBeatRequest) (*pb.HeartBeatResponse, error) {
	log.Printf("[Node %s] HearBeat received from leader\n", s.NodeId)
	s.ResetElectionTimer()
	return &pb.HeartBeatResponse{}, nil
}

func (s *PaxosServer) startHearBeat() {
	ticker := time.NewTicker(150 * time.Microsecond)
	defer ticker.Stop()

	for {
		<-ticker.C
		s.Mu.Lock()
		if s.State != Leader {
			s.Mu.Unlock()
			log.Printf("[Node %s] is not the leader, stopping hearbeat \n", s.NodeId)
			return
		}
		s.Mu.Unlock()
		for _, peerAddr := range s.Peers {
			if peerAddr == s.NodeId {
				continue
			}
			go s.SendHeartBeat(peerAddr)
		}
	}
}

func (s *PaxosServer) SendHeartBeat(peer string) {
	conn, err := utils.Connect(peer)
	if err != nil {
		log.Printf("[Node: %s] Cannot connect to send hearbeat to %s: %v\n", s.NodeId, peer, err)
		return
	}
	defer conn.Close()

	client := pb.NewPaxosClient(conn)
	client.HeartBeat(context.Background(), &pb.HeartBeatRequest{})
	log.Printf("[Node: %s] Sent hearbeat to %s\n", s.NodeId, peer)
}
