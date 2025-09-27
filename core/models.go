package core

import (
	"sync"

	pb "paxos/proto"

	"github.com/redis/go-redis/v9"
)

type PaxosServer struct {
	pb.UnimplementedPaxosServer
	RedisClient            *redis.Client
	Mu                     sync.Mutex
	LastExecSeq            int64
	Pending                map[int64]*pb.ClientRequest
	NodeId                 string
	IsLeader               bool
	AcceptedSequenceNumber int64
	Peers                  []string
	CurrentBallot          *pb.BallotNum
}

type AcceptLogEntry struct {
	Ballot         *pb.BallotNum
	Message        *pb.ClientRequest
	SequenceNumber int64
}
