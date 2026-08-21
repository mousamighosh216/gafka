package main

import (
	"context"
	"log"
	"time"

	pb "gafka/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("didn't connect to: %v", err)
	}
	defer conn.Close()

	client := pb.NewEventServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	res, err := client.SendEvent(ctx, &pb.EventRequest{
		EventId:         "8",
		EventType:       "login",
		UserId:          "user-1",
		Clienttimestamp: time.Now().Unix(),
	})

	if err != nil {
		log.Fatal(err)
	}

	log.Println("Response:", res.Success, res.Message)
}
