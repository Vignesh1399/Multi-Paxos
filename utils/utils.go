package utils

import (
	"fmt"
	"log"

	pb "paxos/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func Connect(node string) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(node, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Println("Failed to connect to node ", node, "error", err)
	} else {
		// log.Println("Connected to node: ", node)
		return conn, nil
	}
	return nil, fmt.Errorf("failed to connect to node %s", node)
}

func IsBallotGreaterThanEqual(b1, b2 *pb.BallotNum) bool {
	if b1 == nil || b2 == nil {
		return b1 != nil
	}
	if b1.GetBallotSequenceNumber() > b2.GetBallotSequenceNumber() {
		return true
	}
	if b1.GetBallotSequenceNumber() == b2.GetBallotSequenceNumber() {
		return b1.GetProcessId() >= b2.GetProcessId()
	}
	return false
}

func RemoveAllByValue(s []string, value string) []string {
	result := make([]string, 0, len(s))
	for _, v := range s {
		if v != value {
			result = append(result, v)
		}
	}
	return result
}
