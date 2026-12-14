package trip

import (
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	tripv1 "github.com/Kirill1705/m3305_vikhrenko_go/internal/generated/trip/v1"
)

type internalFailure struct{ cause error }

func (failure internalFailure) Error() string { return "internal server error" }

func (failure internalFailure) GRPCStatus() *status.Status {
	return status.New(codes.Internal, failure.Error())
}

func (failure internalFailure) Unwrap() error { return failure.cause }

func rpcError(err error) error {
	var validation *domain.ValidationError
	switch {
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, validation.Error())
	case errors.Is(err, domain.ErrTripNotFound):
		return status.Error(codes.NotFound, domain.ErrTripNotFound.Error())
	case errors.Is(err, domain.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, domain.ErrTripCompleted.Error())
	case errors.Is(err, domain.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, domain.ErrDriverBusy.Error())
	default:
		return internalFailure{cause: err}
	}
}

func parseID(value, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, &domain.ValidationError{Field: field, Reason: "must be a nonzero UUID"}
	}
	return id, nil
}

func readCoordinates(value *tripv1.Coordinates, field string) (domain.Coordinates, error) {
	if value == nil {
		return domain.Coordinates{}, &domain.ValidationError{Field: field, Reason: "is required"}
	}
	return domain.Coordinates{Latitude: value.GetLatitude(), Longitude: value.GetLongitude()}, nil
}

func readTime(value *timestamppb.Timestamp) (time.Time, error) {
	if err := value.CheckValid(); err != nil {
		return time.Time{}, &domain.ValidationError{Field: "recorded_at", Reason: "must be a valid timestamp"}
	}
	return value.AsTime(), nil
}

func writeTime(value *time.Time) *timestamppb.Timestamp {
	if value == nil {
		return nil
	}
	return timestamppb.New(*value)
}

func coordinates(value domain.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: value.Latitude, Longitude: value.Longitude}
}

func position(value domain.Position) *tripv1.Position {
	return &tripv1.Position{
		Id: value.ID, TripId: value.TripID.String(),
		Coordinates: coordinates(value.Coordinates), RecordedAt: timestamppb.New(value.RecordedAt),
	}
}

func tripMessage(value domain.Trip) *tripv1.Trip {
	state := tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch value.Status {
	case domain.StatusActive:
		state = tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domain.StatusCompleted:
		state = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	}
	var startedAt *timestamppb.Timestamp
	if !value.StartedAt.IsZero() {
		startedAt = timestamppb.New(value.StartedAt)
	}
	return &tripv1.Trip{
		Id: value.Id.String(), UserId: value.UserId.String(), DriverId: value.DriverId.String(),
		StartPoint: coordinates(value.StartPoint), EndPoint: coordinates(value.EndPoint), Price: value.Price,
		Status: state, StartedAt: startedAt, FinishedAt: writeTime(value.FinishedAt),
		LastPositionAt: writeTime(value.LastPositionAt),
	}
}
