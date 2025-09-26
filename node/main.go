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
	pb.RegisterPaxosServer(s, &core.PaxosServer{RedisClient: rdb, LastExecSeq: 0, Pending: make(map[int64]*pb.ClientRequest), NodeId: fmt.Sprintf("node:%d", *port)})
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
