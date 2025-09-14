package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pb "grpc-hw.vigneshrc.net/proto"
)

const (
	defaultName = "world"
)

var (
	port = flag.Int("port", 50051, "The server port")
	name = flag.String("name", defaultName, "Name to greet")
)

// server is used to implement helloworld.GreeterServer.
type server struct {
	pb.UnimplementedGreeterServer
}

// SayHello implements helloworld.GreeterServer
// client creates a context, server accepts a context

func (s *server) SayHello(_ context.Context, in *pb.HelloRequest) (*pb.HelloReply, error) {
	log.Printf("Received: %v", in.GetName())
	return &pb.HelloReply{Message: "Hello " + in.GetName()}, nil
}

func main() {
	flag.Parse()
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}
	s := grpc.NewServer()
	pb.RegisterGreeterServer(s, &server{})
	log.Printf("server listening at %v", lis.Addr())
	go func() {
		if err := s.Serve(lis); err != nil {
			log.Fatalf("failed to serve: %v", err)
		}
	}()

	var allAddrs []string
	for p := 50051; p <= 50055; p++ {
		allAddrs = append(allAddrs, fmt.Sprintf("localhost:%d", p))
	}

	selfAddr := fmt.Sprintf("localhost:%d", *port)
	var peerAddrs []string
	for _, addr := range allAddrs {
		if addr != selfAddr {
			peerAddrs = append(peerAddrs, addr)
		}
	}

	log.Printf("Self Address: %s", selfAddr)
	log.Printf("Peer Addresses: %v", peerAddrs)

	var peerConns [](*grpc.ClientConn)
	var peerClients []pb.GreeterClient
	for _, addr := range peerAddrs {
		var conn *grpc.ClientConn
		var err error
		var r *pb.HelloReply
		for i := 0; i < 20; i++ {
			conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				log.Printf("Waiting for %s to be available... (%d/20)", addr, i+1)
				time.Sleep(5 * time.Second)
				continue
			}
			c := pb.NewGreeterClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			r, err = c.SayHello(ctx, &pb.HelloRequest{Name: *name})
			cancel()
			if err == nil {
				log.Printf("Greeting from %s: %s", addr, r.GetMessage())
				peerConns = append(peerConns, conn)
				peerClients = append(peerClients, c)
				break
			}
			log.Printf("Waiting for %s to respond... (%d/20)", addr, i+1)
			time.Sleep(5 * time.Second)
		}
		if err != nil {
			log.Printf("Could not greet %s after retries: %v", addr, err)
		}
	}

	go func() {
		for {
			for i, c := range peerClients {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				r, err := c.SayHello(ctx, &pb.HelloRequest{Name: *name})
				cancel()
				if err != nil {
					log.Printf("Could not greet %s: %v", peerAddrs[i], err)
				} else {
					log.Printf("Greeting from %s: %s", peerAddrs[i], r.GetMessage())
				}
			}
			time.Sleep(1 * time.Second)
		}
	}()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	<-sigs
	log.Println("Interrupt received, closing peer connections...")
	for _, conn := range peerConns {
		conn.Close()
	}
	os.Exit(0)
}
