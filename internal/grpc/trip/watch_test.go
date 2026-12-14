package trip

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	tripv1 "github.com/Kirill1705/m3305_vikhrenko_go/internal/generated/trip/v1"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/subscriptions"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestWatchOverGRPC(t *testing.T) {
	hub := subscriptions.New()
	get := NewMockgetter(gomock.NewController(t))
	id := uuid.New()
	get.EXPECT().Execute(gomock.Any(), id).Return(domain.Trip{Status: domain.StatusActive}, nil).Times(2)
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	tripv1.RegisterTripServiceServer(server, New(nil, get, nil, nil, nil, hub))
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := tripv1.NewTripServiceClient(conn)
	req := &tripv1.WatchTripPositionsRequest{TripId: id.String()}
	first, err := client.WatchTripPositions(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	secondCtx, cancelSecond := context.WithCancel(ctx)
	defer cancelSecond()
	second, err := client.WatchTripPositions(secondCtx, req)
	if err != nil {
		t.Fatal(err)
	}
	for _, watch := range []tripv1.TripService_WatchTripPositionsClient{first, second} {
		if _, err := watch.Header(); err != nil {
			t.Fatal(err)
		}
	}

	const pointID = 10
	hub.Publish(domain.Position{ID: pointID, TripID: id, RecordedAt: time.Now()})
	for _, watch := range []tripv1.TripService_WatchTripPositionsClient{first, second} {
		point, err := watch.Recv()
		if err != nil || point.GetId() != pointID {
			t.Fatalf("watch received %v (%v)", point, err)
		}
	}
	cancelSecond()
	if _, err := second.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("cancelled stream: %v", err)
	}
	hub.Finish(id)
	if _, err := first.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("finished stream: %v", err)
	}
}

type blockedStream struct {
	grpc.ServerStream
	ctx      context.Context
	ready    chan struct{}
	started  chan struct{}
	released chan struct{}
}

func (stream blockedStream) Context() context.Context { return stream.ctx }

func (stream blockedStream) SendHeader(metadata.MD) error {
	close(stream.ready)
	return nil
}

func (stream blockedStream) Send(*tripv1.Position) error {
	close(stream.started)
	<-stream.ctx.Done()
	close(stream.released)
	return stream.ctx.Err()
}

func TestSlowStreamReturnsWhileSendIsBlocked(t *testing.T) {
	hub := subscriptions.New()
	get := NewMockgetter(gomock.NewController(t))
	id := uuid.New()
	get.EXPECT().Execute(gomock.Any(), id).Return(domain.Trip{Status: domain.StatusActive}, nil)
	server := New(nil, get, nil, nil, nil, hub)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream := blockedStream{ctx: ctx, ready: make(chan struct{}), started: make(chan struct{}), released: make(chan struct{})}
	result := make(chan error, 1)
	go func() {
		result <- server.WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: id.String()}, stream)
	}()
	waitSignal(t, ctx, stream.ready)
	hub.Publish(domain.Position{TripID: id})
	waitSignal(t, ctx, stream.started)
	for range 64 {
		hub.Publish(domain.Position{TripID: id})
	}
	select {
	case err := <-result:
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("overflow returned %v", err)
		}
	case <-ctx.Done():
		t.Fatal("blocked Send prevented the handler from returning")
	}
	cleanupCtx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	cancel()
	waitSignal(t, cleanupCtx, stream.released)
}

func waitSignal(t *testing.T, ctx context.Context, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
