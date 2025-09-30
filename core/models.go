package core

import (
	"sync"
	"time"

	pb "paxos/proto"

	"github.com/redis/go-redis/v9"
)

type ServerState int

const (
	Follower ServerState = iota
	Candidate
	Leader
)

func (s ServerState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

type PaxosServer struct {
	pb.UnimplementedPaxosServer
	RedisClient            *redis.Client
	Mu                     sync.Mutex
	LastExecSeq            int64
	Pending                map[int64]*pb.ClientRequest
	NodeId                 string
	AcceptedSequenceNumber int64
	Peers                  []string
	CurrentBallot          *pb.BallotNum
	ElectionTimer          *time.Timer
	State                  ServerState
	LastPrepareReceived    time.Time
	Port                   int64
}

type AcceptLogEntry struct {
	Ballot         *pb.BallotNum
	Message        *pb.ClientRequest
	SequenceNumber int64
}
