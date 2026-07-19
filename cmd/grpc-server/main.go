package main
import (
	"context"
	"log"
	"net"
	"time"

	pb "gafka/proto"
	"gafka/internal/event"
	"gafka/internal/producer"
	
	"google.golang.org/grpc"
)

type server struct {
	pb.UnimplementedEventServiceServer
	producer producer.Producer
}

func (s *server) SendEvent(
    ctx context.Context,
    req *pb.EventRequest,
) (*pb.EventResponse, error) {

	log.Println("Received event:", req.EventId)
    evt := event.Event{
		ID:        req.EventId,
		Type:      req.EventType,
		UserID:    req.UserId,
		ClientTimestamp: time.Unix(req.Clienttimestamp, 0),
		ServerTimestamp: time.Now(),
	}

    log.Println("Publishing to Kafka...")
	err := s.producer.Publish(ctx, evt)
    if err != nil {
        log.Printf("Publish failed: %v", err)
        return nil, err
    }
    log.Println("Publish finished..")

    return &pb.EventResponse{
        Success: true,
        Message: "Event published to Kafka",
    }, nil
}

func main() {

    kafkaProducer, err := producer.NewKafkaProducer([]string{"localhost:9092"},)
    if err != nil {
        log.Fatal(err)
    }
    defer kafkaProducer.Close()

    lis, err := net.Listen("tcp", ":50051")
    if err != nil {
        log.Fatal(err)
    }

    grpcServer := grpc.NewServer()

    pb.RegisterEventServiceServer(
        grpcServer,
        &server{
            producer: kafkaProducer,
        },
    )

    log.Println("Server running on :50051")

    if err := grpcServer.Serve(lis); err != nil {
        log.Fatal(err)
    }
}

