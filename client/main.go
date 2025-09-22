package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"paxos/proto"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client struct {
	id      string
	timeout time.Duration
}

type TransactionInfo struct {
	fromId string
	toId   string
	amount int32
}

type TransactionSet struct {
	setId        string
	transactions []TransactionInfo
	nodes        []string
}

func (c *Client) SubmitTransaction(ctx context.Context, paxosClient proto.PaxosClient, toId string, amount int32) (*proto.ClientReply, error) {
	slog.Debug("Client '%s' is submitting transaction: %s -> %s, Amount: %d", c.id, c.id, toId, amount)
	req := &proto.ClientRequest{
		Transaction: &proto.Transaction{
			FromClientId: c.id,
			ToClientId:   toId,
			Amount:       amount,
		},
		Timestamp: time.Now().UnixNano(),
		ClientId:  c.id,
	}
	reply, err := paxosClient.Request(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("client '%s' failed to submit transaction: %w", c.id, err)
	}
	return reply, nil
}

func parseTransactionString(txString string) (TransactionInfo, error) {
	re := regexp.MustCompile(`\(([^,]+),([^,]+),([^)]+)\)`)
	matches := re.FindStringSubmatch(txString)

	if len(matches) != 4 {
		return TransactionInfo{}, fmt.Errorf("no valid transaction found in string: %s", txString)
	}
	fromId := strings.TrimSpace(matches[1])
	toId := strings.TrimSpace(matches[2])
	amountStr := strings.TrimSpace(matches[3])

	amount, err := strconv.Atoi(amountStr)
	if err != nil {
		return TransactionInfo{}, fmt.Errorf("invalid amount '%s' in transaction: %w", amountStr, err)
	}
	return TransactionInfo{
		fromId: fromId,
		toId:   toId,
		amount: int32(amount),
	}, nil
}

func parseNodesString(nodesString string) ([]string, error) {
	// Trim unwanted characters like brackets, spaces and quotes
	s := strings.Trim(nodesString, `[]" `)
	if s == "" {
		return []string{}, nil
	}
	nodes := strings.Split(s, ",")
	for i, node := range nodes {
		trimmedNode := strings.TrimSpace(node)
		if trimmedNode == "" {
			return nil, fmt.Errorf("empty node address found in list: %s", nodesString)
		}
		nodes[i] = trimmedNode
	}
	return nodes, nil
}

func connectToNode(nodes []string, timeout time.Duration) (*grpc.ClientConn, error) {
	for _, addr := range nodes {
		slog.Debug("Connecting to node: %s", addr)
		_, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			slog.Debug("Failed to connect to node %s: %v", addr, err)
			continue
		} else {
			slog.Debug("Successfully connected to node: %s", addr)
			return conn, nil
		}
	}
	return nil, fmt.Errorf("could not connect to any provided nodes: %v", nodes)
}

func main() {
	csvPath := flag.String("csv", "transactions.csv", "Path to the CSV file containing transactions")
	flag.Parse()
	// Create 10 clients
	clients := make(map[string]*Client)
	for i := 0; i < 10; i++ {
		clientId := string('A' + i)
		clients[clientId] = &Client{id: clientId, timeout: 2 * time.Second}
	}
	file, err := os.Open(*csvPath)
	if err != nil {
		slog.Error("Failed to open CSV file", "error", err)
		return
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		slog.Error("Failed to parse CSV: %v", err)
	}

	var transactionSets []TransactionSet
	var currentSet *TransactionSet

	for i, record := range records {
		if i == 0 {
			continue
		}
		if len(record) < 3 {
			slog.Debug("Skipping malformed row %d: %v", i+1, record)
			continue
		}

		setIdStr := strings.TrimSpace(record[0])
		txString := strings.TrimSpace(record[1])
		nodesString := strings.TrimSpace(record[2])

		if setIdStr != "" {
			if currentSet != nil {
				transactionSets = append(transactionSets, *currentSet)
			}
			nodes, err := parseNodesString(nodesString)
			if err != nil {
				slog.Debug("Error parsing nodes for new set '%s' on row %d: %v. Skipping set.", setIdStr, i+1, err)
				currentSet = nil
				continue
			}
			currentSet = &TransactionSet{setId: setIdStr, nodes: nodes, transactions: []TransactionInfo{}}
		}

		if currentSet == nil {
			slog.Debug("No valid current transaction set for row %d. Skipping transaction.", i+1)
			continue
		}

		tx, err := parseTransactionString(txString)
		if err != nil {
			slog.Debug("Error parsing transaction on row %d: %v. Skipping transaction.", i+1, err)
			continue
		}
		currentSet.transactions = append(currentSet.transactions, tx)
	}
	if currentSet != nil {
		transactionSets = append(transactionSets, *currentSet)
	}

	// Process each transaction set.
	for _, set := range transactionSets {
		slog.Info("Starting processing", "set", set.setId)

		// Group transactions within this set by the initiating client.
		clientTxsInSet := make(map[string][]TransactionInfo)
		for _, tx := range set.transactions {
			clientTxsInSet[tx.fromId] = append(clientTxsInSet[tx.fromId], tx)
		}

		// Determine the maximum number of transactions for any client, which defines the number of waves.
		maxWaves := 0
		for clientID, txs := range clientTxsInSet {
			slog.Debug("Client has transactions in this set", "client", clientID, "count", len(txs))
			if len(txs) > maxWaves {
				maxWaves = len(txs)
			}
		}

		// Execute transactions in parallel waves.
		for wave := 0; wave < maxWaves; wave++ {
			slog.Info("--- Starting execution wave", "set", set.setId, "wave", wave+1)
			var wg sync.WaitGroup

			// In each wave, execute the Nth transaction for each client that has one.
			for clientID, txs := range clientTxsInSet {
				if wave < len(txs) {
					wg.Add(1)
					tx := txs[wave]
					client := clients[clientID]

					go func(c *Client, transaction TransactionInfo, nodes []string) {
						defer wg.Done()

						conn, err := connectToNode(nodes, c.timeout)
						if err != nil {
							slog.Error("Client could not connect to any nodes for transaction", "client", c.id, "error", err)
							return
						}
						defer conn.Close()

						paxosClient := proto.NewPaxosClient(conn)

						ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
						defer cancel()

						reply, err := c.SubmitTransaction(ctx, paxosClient, transaction.toId, transaction.amount)
						if err != nil {
							slog.Error("Transaction failed", "set", set.setId, "wave", wave+1, "client", c.id, "error", err)
						} else {
							slog.Info("Transaction reply received", "set", set.setId, "wave", wave+1, "client", c.id, "success", reply.Success, "ballot", reply.BallotNumber)
						}
					}(client, tx, set.nodes)
				}
			}
			wg.Wait()
			slog.Info("--- Finished execution wave", "set", set.setId, "wave", wave+1)
			time.Sleep(1 * time.Second) // Pause between waves for readability.
		}
		slog.Info("--- Finished processing", "set", set.setId)
	}
	slog.Info("All transaction sets have been processed.")
}
