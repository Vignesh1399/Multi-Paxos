package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"math/rand"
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
	amount int
}

type TransactionSet struct {
	id           string
	transactions []TransactionInfo
}

func readCSV(file *os.File) ([][]string, error) {
	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}
	return records, nil
}

func parseTransactionString(txString string) (TransactionInfo, error) {
	transactions := TransactionInfo{}
	re := regexp.MustCompile(`\(([^,]+),([^,]+),([^)]+)\)`)
	matches := re.FindStringSubmatch(txString)

	if len(matches) != 4 {
		return TransactionInfo{}, fmt.Errorf("invalid transaction string: %s", txString)
	}
	transactions.fromId = strings.TrimSpace(matches[1])
	transactions.toId = strings.TrimSpace(matches[2])
	amountStr := strings.TrimSpace(matches[3])

	amount, err := strconv.Atoi(amountStr)
	if err != nil {
		return TransactionInfo{}, fmt.Errorf("invalid amount in transaction string: %s", txString)
	}
	transactions.amount = amount
	return transactions, nil
}

func preProcess(records [][]string, clients map[string]*Client) ([]TransactionSet, error) {
	transactionSets := []TransactionSet{}
	currentSet := "0"

	for i, record := range records {
		if i == 0 {
			continue
		}

		if len(record) < 3 {
			log.Println("Skipping malformed row ", i+1, "record", record)
			continue
		}

		setIdstring := strings.TrimSpace(record[0])
		txString := strings.TrimSpace(record[1])

		if setIdstring != currentSet && setIdstring != "" {
			transactionSets = append(transactionSets, TransactionSet{})
			transactionSets[len(transactionSets)-1].id = setIdstring
			currentSet = setIdstring
		}

		tx, err := parseTransactionString(txString)
		if err != nil {
			log.Fatalln("Failed to parse transaction string", "error", err)
			continue
		}

		lastSet := len(transactionSets) - 1
		transactionSets[lastSet].transactions = append(transactionSets[lastSet].transactions, tx)
	}
	//log.Println("Transaction sets", transactionSets)
	return transactionSets, nil
}

func connect(nodes []string, index int) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(nodes[index], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Println("Failed to connect to node ", nodes[index], "error", err)
	} else {
		log.Println("Connected to node: ", nodes[index])
		return conn, nil
	}
	return nil, fmt.Errorf("failed to connect to node %s", nodes[index])
}

func (c *Client) SubmitTransaction(ctx context.Context, paxosClient proto.GreeterClient, toId string, amount int) (*proto.HelloReply, error) {
	log.Printf("Client '%s' is submitting transaction: %s -> %s, Amount: %d\n", c.id, c.id, toId, amount)
	// request := &proto.ClientRequest{
	// 	Transaction: &proto.Transaction{
	// 		FromClientId: c.id,
	// 		ToClientId:   toId,
	// 		Amount:       int32(amount),
	// 	},
	// 	Timestamp: time.Now().UnixNano(),
	// 	ClientId:  c.id,
	// }
	request := &proto.HelloRequest{
		Name: c.id,
	}

	reply, err := paxosClient.SayHello(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("Client %s, failed to submit transaction: %w", c.id, err)
	}
	return reply, nil
}

func fireTransactionsInParallel(transactions TransactionSet, clients map[string]*Client, clientTxsInSet map[string][]TransactionInfo) {
	var nodes []string = []string{"localhost:50051", "localhost:50052", "localhost:50053", "localhost:50054", "localhost:50055"}
	// randomly shuffle nodes
	for i := range nodes {
		j := rand.Intn(i + 1)
		nodes[i], nodes[j] = nodes[j], nodes[i]
	}
	for _, tx := range transactions.transactions {
		clientTxsInSet[tx.fromId] = append(clientTxsInSet[tx.fromId], tx)
	}
	maxWaves := 0
	for clientId, clientTxs := range clientTxsInSet {
		log.Printf("Client %s has %d transactions", clientId, len(clientTxs))
		if len(clientTxs) > maxWaves {
			maxWaves = len(clientTxs)
		}
	}
	for i := 0; i < maxWaves; i++ {
		var wg sync.WaitGroup
		for clientId, clientTxs := range clientTxsInSet {
			if i < len(clientTxs) {
				tx := clientTxs[i]
				client := clients[clientId]
				wg.Go(func() {
					var success = false
					var index = 0
					for !success {
						conn, err := connect(nodes, index)
						if err != nil {
							log.Println("Client could not connect to any nodes for transaction", "client", client.id, "error", err)
							return
						}
						defer conn.Close()
						paxosClient := proto.NewGreeterClient(conn)
						ctx, cancel := context.WithTimeout(context.Background(), client.timeout)
						defer cancel()
						reply, err := client.SubmitTransaction(ctx, paxosClient, tx.toId, tx.amount)
						if err != nil {
							log.Println("Transaction failed", "wave", i+1, "client", client.id, "error", err)
						} else {
							log.Println("Transaction reply received", "wave", i+1, "client", client.id, "success", reply.Message)
							success = true
						}
						index += 1
						index = index % len(nodes)
					}
				})

			}
		}
		wg.Wait()
		log.Println("Finished execution wave", i+1)
		time.Sleep(1 * time.Second)
	}

}

func main() {
	csvPath := flag.String("csv", "transactions.csv", "Path to the CSV file containing transactions")
	flag.Parse()

	clients := make(map[string]*Client)
	for i := 0; i < 10; i++ {
		clientId := string('A' + i)
		clients[clientId] = &Client{
			id:      clientId,
			timeout: 2 * time.Second,
		}
	}
	file, err := os.Open(*csvPath)
	if err != nil {
		log.Fatalln("Failed to open CSV file", "error", err)
		return
	}
	defer file.Close()

	records, err := readCSV(file)

	if err != nil {
		log.Fatalln("Failed to read CSV file", "error", err)
		return
	}

	transactionSets, err := preProcess(records, clients)
	if err != nil {
		log.Fatalln("Failed to preprocess transactions", "error", err)
		return
	}

	scanner := bufio.NewScanner(os.Stdin)

	for set, transactions := range transactionSets {
		fmt.Printf("Press 'y' to process Set %d, or 'n' to exit: ", set+1)
		scanner.Scan()
		input := scanner.Text()
		clientTxsInSet := make(map[string][]TransactionInfo)
		if strings.ToLower(input) == "y" {
			fireTransactionsInParallel(transactions, clients, clientTxsInSet)
		} else {
			log.Println("Exiting...")
			return
		}
	}
}
