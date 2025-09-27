package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"paxos/core"
	pb "paxos/proto"
	"paxos/utils"
	"syscall"

	"github.com/redis/go-redis/v9"

	"google.golang.org/grpc"
)

var (
	port       = flag.Int("port", 50051, "The server port")
	redis_port = flag.Int("redis_port", 6379, "The redis port")
)

func main() {
	flag.Parse()
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Println("failed to listen: ", err)
	}
	s := grpc.NewServer()
	rdb := redis.NewClient(&redis.Options{
		Addr:     fmt.Sprintf("localhost:%d", *redis_port),
		Password: "", // no password set
		DB:       0,  // use default DB
	})
	defer rdb.Close()
	isLeader := false
	if *port == 50051 {
		isLeader = true
	} else {
		isLeader = false
	}
	// hard code leader nodeId
	LeadernodeId := int64(50051)
	nodeId := fmt.Sprintf("node:%d", *port)
	all_peers := []string{
		"localhost:50051",
		"localhost:50052",
		"localhost:50053",
		"localhost:50054",
		"localhost:50055",
	}
	// since we accquire a mutex, we have to remove current node from peer
	peers := utils.RemoveAllByValue(all_peers, fmt.Sprintf("localhost:%d", *port))

	pb.RegisterPaxosServer(s, &core.PaxosServer{
		RedisClient:            rdb,
		LastExecSeq:            0,
		Pending:                make(map[int64]*pb.ClientRequest),
		IsLeader:               isLeader,
		AcceptedSequenceNumber: 0,
		Peers:                  peers,
		CurrentBallot: &pb.BallotNum{
			BallotSequenceNumber: 1,
			ProcessId:            LeadernodeId,
		},
		NodeId: nodeId,
	})

	log.Println("server listening at", lis.Addr())
	go func() {
		if err := s.Serve(lis); err != nil {
			log.Println("failed to serve:", err)
		}
	}()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	<-sigs
	log.Println("Interrupt received, closing peer connections...")
}
