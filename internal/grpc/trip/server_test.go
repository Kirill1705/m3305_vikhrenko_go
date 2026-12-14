package trip

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	tripv1 "github.com/Kirill1705/m3305_vikhrenko_go/internal/generated/trip/v1"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/model"
)

func TestTripRPCMappings(t *testing.T) {
	id := uuid.New()
	user := uuid.New()
	driver := uuid.New()
	ctx := t.Context()
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	value := domain.Trip{
		Id: id, UserId: user, DriverId: driver, Status: domain.StatusCompleted,
		StartedAt: at, FinishedAt: &at, Price: 100,
	}
	point := domain.Position{ID: 42, TripID: id, RecordedAt: at}

	checks := []struct {
		name string
		want codes.Code
		err  error
	}{
		{"success", codes.OK, nil},
		{"validation", codes.InvalidArgument, &domain.ValidationError{Field: "test", Reason: "invalid"}},
		{"not found", codes.NotFound, domain.ErrTripNotFound},
		{"completed", codes.FailedPrecondition, domain.ErrTripCompleted},
		{"driver busy", codes.AlreadyExists, domain.ErrDriverBusy},
		{"internal", codes.Internal, fmt.Errorf("private database detail")},
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			controller := gomock.NewController(t)
			create := NewMockcreator(controller)
			get := NewMockgetter(controller)
			finish := NewMockgetter(controller)
			save := NewMockpositionSaver(controller)
			list := NewMockpositionLister(controller)
			server := New(create, get, finish, save, list, nil)
			err := check.err
			if err != nil {
				err = fmt.Errorf("usecase: %w", err)
			}
			create.EXPECT().Execute(ctx, domain.TripData{UserId: user, DriverId: driver, Price: 100}, nil).
				Return(model.CreateResult{Trip: value}, err)
			get.EXPECT().Execute(ctx, id).Return(value, err)
			finish.EXPECT().Execute(ctx, id).Return(value, err)
			save.EXPECT().Execute(ctx, domain.Position{TripID: id, RecordedAt: at}).Return(point, err)
			list.EXPECT().Execute(ctx, id).Return([]domain.Position{point}, err)

			created, errCreate := server.CreateTrip(ctx, &tripv1.CreateTripRequest{
				UserId: user.String(), DriverId: driver.String(),
				StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{}, Price: 100,
			})
			got, errGet := server.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
			completed, errFinish := server.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id.String()})
			added, errAdd := server.AddPosition(ctx, &tripv1.AddPositionRequest{
				TripId:      id.String(),
				Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(at),
			})
			points, errList := server.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id.String()})
			for index, result := range []error{errCreate, errGet, errFinish, errAdd, errList} {
				if status.Code(result) != check.want {
					t.Fatalf("method %d: wanted %s, got %v", index, check.want, result)
				}
			}
			if check.want == codes.OK && (created.GetId() != id.String() || got.GetPrice() != 100 ||
				completed.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED || added.GetId() != 42 ||
				len(points.GetPositions()) != 1 || points.GetPositions()[0].GetTripId() != id.String()) {
				t.Fatal("invalid success response")
			}
			if check.want == codes.Internal && status.Convert(errGet).Message() != "internal server error" {
				t.Fatal("internal error detail leaked")
			}
		})
	}
}

func TestPresenceAndTimestamp(t *testing.T) {
	server := &Server{}
	ctx := t.Context()
	if _, err := server.CreateTrip(ctx, nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing create request: %v", err)
	}
	if _, err := server.AddPosition(ctx, &tripv1.AddPositionRequest{
		TripId: uuid.NewString(), Coordinates: &tripv1.Coordinates{},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing timestamp: %v", err)
	}
	if _, err := readTime(&timestamppb.Timestamp{Nanos: -1}); err == nil {
		t.Fatal("invalid nanos were accepted")
	}
	at, err := readTime(&timestamppb.Timestamp{})
	if err != nil || !at.Equal(time.Unix(0, 0)) {
		t.Fatalf("Unix epoch should be valid: %s (%v)", at, err)
	}
	zero := time.Time{}
	result := tripMessage(domain.Trip{LastPositionAt: &zero})
	if result.StartedAt != nil || result.FinishedAt != nil || !result.GetLastPositionAt().AsTime().Equal(zero) {
		t.Fatal("absent time and explicit year one must remain distinct")
	}
	if !position(domain.Position{}).GetRecordedAt().AsTime().Equal(zero) {
		t.Fatal("explicit minimum timestamp disappeared from the response")
	}
}
