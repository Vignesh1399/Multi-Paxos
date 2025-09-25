package utils

import (
	"fmt"
	"log"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func Connect(node string) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(node, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Println("Failed to connect to node ", node, "error", err)
	} else {
		log.Println("Connected to node: ", node)
		return conn, nil
	}
	return nil, fmt.Errorf("failed to connect to node %s", node)
}
