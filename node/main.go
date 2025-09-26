package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"

	pb "paxos/proto"

	"github.com/redis/go-redis/v9"

	"google.golang.org/grpc"
)

var (
	port       = flag.Int("port", 50051, "The server port")
	redis_port = flag.Int("redis_port", 6379, "The redis port")
)

// server is used to implement helloworld.GreeterServer.
type Server struct {
	pb.UnimplementedPaxosServer
	redisClient *redis.Client
	mu          sync.Mutex
	lastExecSeq int64
	pending     map[int64]*pb.ClientRequest
}

// SayHello implements helloworld.GreeterServer
// client creates a context, server accepts a context

// func (s *Server) SayHello(_ context.Context, in *pb.HelloRequest) (*pb.HelloReply, error) {
// 	log.Println("Received: ", in.GetName())
// 	return &pb.HelloReply{Message: "Hello " + in.GetName() + ", I am " + *name}, nil
// }

func (s *Server) Commit(ctx context.Context, request *pb.CommitRequest) (*pb.CommitResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	seq := request.GetSequenceNumber()
	msg := request.GetMessage()

	if seq <= s.lastExecSeq {
		log.Println("Ignore already execute request, sequence number", seq)
		return &pb.CommitResponse{Success: true}, nil
	}

	log.Println("Received commit for sequence number", seq)
	log.Println("Storing in buffer")
	s.pending[seq] = msg

	for {
		nextSeq := s.lastExecSeq + 1
		msgToExecute, ok := s.pending[nextSeq]
		if !ok {
			break
		}
		err := s.executeTransaction(ctx, nextSeq, msgToExecute)
		if err != nil {
			log.Println("Failed to execute transaction:", "sequence number", seq, "error", err)
			return nil, fmt.Errorf("failed to execute transaction: %v", err)
		}
		delete(s.pending, nextSeq)
		s.lastExecSeq = nextSeq
	}
	return &pb.CommitResponse{Success: true}, nil
}

func (s *Server) executeTransaction(ctx context.Context, seq int64, msg *pb.ClientRequest) error {
	pipe := s.redisClient.TxPipeline()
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
	pb.RegisterPaxosServer(s, &Server{redisClient: rdb, lastExecSeq: 0, pending: make(map[int64]*pb.ClientRequest)})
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
