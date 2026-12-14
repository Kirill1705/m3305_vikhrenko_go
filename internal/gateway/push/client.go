package push

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	pushv1 "github.com/Kirill1705/m3305_vikhrenko_go/internal/generated/push/v1"
)

type Client struct {
	conn    *grpc.ClientConn
	stub    pushv1.PushServiceClient
	timeout time.Duration
}

func New(addr string, timeout time.Duration, observe grpc.UnaryClientInterceptor) (*Client, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(observe))
	if err != nil {
		return nil, fmt.Errorf("create Push Service connection: %w", err)
	}
	return &Client{conn: conn, stub: pushv1.NewPushServiceClient(conn), timeout: timeout}, nil
}

func (client *Client) RequestPosition(ctx context.Context, trip domain.StaleTrip) error {
	ctx, cancel := context.WithTimeout(ctx, client.timeout)
	defer cancel()
	id, err := uuid.NewRandom()
	if err != nil {
		return fmt.Errorf("generate push request ID: %w", err)
	}
	_, err = client.stub.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId: id.String(), RecipientId: trip.DriverID.String(),
		Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{"trip_id": trip.TripID.String()},
	})
	if err != nil {
		return fmt.Errorf("send position request (%s): %w", status.Code(err), err)
	}
	return nil
}

func (client *Client) Close() error { return client.conn.Close() }
