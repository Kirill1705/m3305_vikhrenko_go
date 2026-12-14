package trip

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	tripv1 "github.com/Kirill1705/m3305_vikhrenko_go/internal/generated/trip/v1"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/subscriptions"
)

const tripIDField = "trip_id"

type Server struct {
	tripv1.UnimplementedTripServiceServer
	create creator
	get    getter
	finish getter
	save   positionSaver
	list   positionLister
	watch  *subscriptions.Positions
}

func New(create creator, get, finish getter, save positionSaver, list positionLister, watch *subscriptions.Positions) *Server {
	return &Server{create: create, get: get, finish: finish, save: save, list: list, watch: watch}
}

func (s *Server) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	data, err := readTripData(req)
	if err != nil {
		return nil, rpcError(err)
	}
	result, err := s.create.Execute(ctx, data, nil)
	if err != nil {
		return nil, rpcError(err)
	}
	return tripMessage(result.Trip), nil
}

func readTripData(req *tripv1.CreateTripRequest) (domain.TripData, error) {
	userID, err := parseID(req.GetUserId(), "user_id")
	if err != nil {
		return domain.TripData{}, err
	}
	driverID, err := parseID(req.GetDriverId(), "driver_id")
	if err != nil {
		return domain.TripData{}, err
	}
	start, err := readCoordinates(req.GetStartPoint(), "start_point")
	if err != nil {
		return domain.TripData{}, err
	}
	end, err := readCoordinates(req.GetEndPoint(), "end_point")
	if err != nil {
		return domain.TripData{}, err
	}
	return domain.TripData{UserId: userID, DriverId: driverID, StartPoint: start, EndPoint: end, Price: req.GetPrice()}, nil
}

func (s *Server) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return readTrip(ctx, req.GetTripId(), s.get)
}

func (s *Server) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return readTrip(ctx, req.GetTripId(), s.finish)
}

func readTrip(ctx context.Context, rawID string, usecase getter) (*tripv1.Trip, error) {
	id, err := parseID(rawID, tripIDField)
	if err != nil {
		return nil, rpcError(err)
	}
	value, err := usecase.Execute(ctx, id)
	if err != nil {
		return nil, rpcError(err)
	}
	return tripMessage(value), nil
}

func (s *Server) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	id, err := parseID(req.GetTripId(), tripIDField)
	if err != nil {
		return nil, rpcError(err)
	}
	point, err := readCoordinates(req.GetCoordinates(), "coordinates")
	if err != nil {
		return nil, rpcError(err)
	}
	at, err := readTime(req.GetRecordedAt())
	if err != nil {
		return nil, rpcError(err)
	}
	value, err := s.save.Execute(ctx, domain.Position{TripID: id, Coordinates: point, RecordedAt: at})
	if err != nil {
		return nil, rpcError(err)
	}
	return position(value), nil
}

func (s *Server) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := parseID(req.GetTripId(), tripIDField)
	if err != nil {
		return nil, rpcError(err)
	}
	route, err := s.list.Execute(ctx, id)
	if err != nil {
		return nil, rpcError(err)
	}
	points := make([]*tripv1.Position, 0, len(route))
	for _, point := range route {
		points = append(points, position(point))
	}
	return &tripv1.ListPositionsResponse{Positions: points}, nil
}

func (s *Server) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	id, err := parseID(req.GetTripId(), tripIDField)
	if err != nil {
		return rpcError(err)
	}
	return s.watchTrip(id, stream)
}

func (s *Server) watchTrip(id uuid.UUID, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	ctx := stream.Context()
	sub, remove := s.watch.Subscribe(id)
	defer remove()
	value, err := s.get.Execute(ctx, id)
	if err != nil {
		return rpcError(err)
	}
	if value.Status == domain.StatusCompleted {
		return nil
	}
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}

	sent := make(chan error, 1)
	sendCtx, stopSend := context.WithCancel(ctx)
	defer stopSend()
	go func() { sent <- sendPositions(sendCtx, stream, sub) }()
	select {
	case err := <-sent:
		return err
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-sub.Done():
		if errors.Is(sub.Err(), subscriptions.ErrSlowSubscriber) {
			return status.Error(codes.ResourceExhausted, subscriptions.ErrSlowSubscriber.Error())
		}
		return nil
	}
}

func sendPositions(ctx context.Context, stream grpc.ServerStreamingServer[tripv1.Position], sub *subscriptions.Subscription) error {
	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case point := <-sub.Points():
			if err := stream.Send(position(point)); err != nil {
				return err
			}
		}
	}
}
