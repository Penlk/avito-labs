package grpc_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Penlk/avito-labs/internal/domain/position"
	domain "github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/domain/trip/vo"
	"github.com/Penlk/avito-labs/internal/domain/validation"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	transport "github.com/Penlk/avito-labs/internal/grpc"
)

const (
	getTripMethod = "GetTrip"
	tripID        = "33333333-3333-4333-8333-333333333333"
	userID        = "22222222-2222-4222-8222-222222222222"
	driverID      = "11111111-1111-4111-8111-111111111111"
)

type dependencies struct {
	creator  *MocktripCreator
	getter   *MocktripGetter
	finisher *MocktripFinisher
	adder    *MockpositionCreator
	lister   *MockpositionLister
	handler  *transport.Handler
	trip     domain.Trip
	position position.Position
	at       time.Time
}

func newDependencies(t *testing.T) *dependencies {
	t.Helper()
	controller := gomock.NewController(t)
	at := time.Date(2025, time.January, 2, 12, 0, 0, 123, time.UTC)
	coordinates, err := vo.NewCoordinates(55, 37)
	if err != nil {
		t.Fatal(err)
	}
	endPoint, err := vo.NewCoordinates(56, 38)
	if err != nil {
		t.Fatal(err)
	}
	price, err := vo.NewPrice(1000)
	if err != nil {
		t.Fatal(err)
	}
	d := &dependencies{
		creator: NewMocktripCreator(controller), getter: NewMocktripGetter(controller),
		finisher: NewMocktripFinisher(controller), adder: NewMockpositionCreator(controller),
		lister: NewMockpositionLister(controller), at: at,
		trip: *domain.RestoreTrip(uuid.MustParse(tripID), uuid.MustParse(driverID), uuid.MustParse(userID),
			endPoint, nil, nil, price, coordinates, at, domain.ActiveState{}),
		position: *position.RestorePosition(42, uuid.MustParse(tripID), coordinates, at),
	}
	d.handler = transport.New(d.creator, d.getter, d.finisher, d.adder, d.lister)
	return d
}

func createRequest() *tripv1.CreateTripRequest {
	return &tripv1.CreateTripRequest{
		UserId: userID, DriverId: driverID, Price: 1000,
		StartPoint: &tripv1.Coordinates{Latitude: 55, Longitude: 37},
		EndPoint:   &tripv1.Coordinates{Latitude: 56, Longitude: 38},
	}
}

func (d *dependencies) addRequest() *tripv1.AddPositionRequest {
	return &tripv1.AddPositionRequest{
		TripId: tripID, Coordinates: &tripv1.Coordinates{Latitude: 55, Longitude: 37},
		RecordedAt: timestamppb.New(d.at),
	}
}

func (d *dependencies) expectedTrip() *tripv1.Trip {
	return &tripv1.Trip{
		Id: tripID, UserId: userID, DriverId: driverID, Price: 1000,
		StartPoint: &tripv1.Coordinates{Latitude: 55, Longitude: 37},
		EndPoint:   &tripv1.Coordinates{Latitude: 56, Longitude: 38},
		Status:     tripv1.TripStatus_TRIP_STATUS_ACTIVE, StartedAt: timestamppb.New(d.at),
	}
}

func (d *dependencies) expectedPosition() *tripv1.Position {
	return &tripv1.Position{
		Id: 42, TripId: tripID, Coordinates: &tripv1.Coordinates{Latitude: 55, Longitude: 37},
		RecordedAt: timestamppb.New(d.at),
	}
}

type method struct {
	name   string
	call   func(context.Context, *transport.Handler) (proto.Message, error)
	expect func(*dependencies, error)
	want   func(*dependencies) proto.Message
}

func methods() []method {
	return []method{
		{
			name: "CreateTrip",
			call: func(ctx context.Context, h *transport.Handler) (proto.Message, error) {
				return h.CreateTrip(ctx, createRequest())
			},
			expect: func(d *dependencies, err error) {
				d.creator.EXPECT().Create(gomock.Any(), gomock.Cond(func(value domain.Trip) bool {
					return value.UserId().String() == userID && value.DriverId().String() == driverID &&
						value.Price().Rubles() == 1000 && value.StartPoint().Latitude() == 55 &&
						value.EndPoint().Longitude() == 38 && value.Id() != uuid.Nil && !value.StartedAt().IsZero()
				})).Return(d.trip, err)
			},
			want: func(d *dependencies) proto.Message { return d.expectedTrip() },
		},
		{
			name: getTripMethod,
			call: func(ctx context.Context, h *transport.Handler) (proto.Message, error) {
				return h.GetTrip(ctx, &tripv1.GetTripRequest{TripId: tripID})
			},
			expect: func(d *dependencies, err error) {
				d.getter.EXPECT().Get(gomock.Any(), uuid.MustParse(tripID)).Return(d.trip, err)
			},
			want: func(d *dependencies) proto.Message { return d.expectedTrip() },
		},
		{
			name: "FinishTrip",
			call: func(ctx context.Context, h *transport.Handler) (proto.Message, error) {
				return h.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: tripID})
			},
			expect: func(d *dependencies, err error) {
				completed := d.trip
				if finishErr := completed.Finish(d.at.Add(time.Minute)); finishErr != nil {
					panic(finishErr)
				}
				d.finisher.EXPECT().Finish(gomock.Any(), uuid.MustParse(tripID)).Return(completed, err)
			},
			want: func(d *dependencies) proto.Message {
				result := d.expectedTrip()
				result.Status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
				result.FinishedAt = timestamppb.New(d.at.Add(time.Minute))
				return result
			},
		},
		{
			name: "AddPosition",
			call: func(ctx context.Context, h *transport.Handler) (proto.Message, error) {
				return h.AddPosition(ctx, &tripv1.AddPositionRequest{
					TripId: tripID, Coordinates: &tripv1.Coordinates{Latitude: 55, Longitude: 37},
					RecordedAt: timestamppb.New(time.Date(2025, time.January, 2, 12, 0, 0, 123, time.UTC)),
				})
			},
			expect: func(d *dependencies, err error) {
				d.adder.EXPECT().Create(gomock.Any(), gomock.Cond(func(value position.Position) bool {
					return value.TripId().String() == tripID && value.Coordinates().Latitude() == 55 &&
						value.Coordinates().Longitude() == 37 && value.RecordedAt().Equal(d.at)
				})).Return(d.position, err)
			},
			want: func(d *dependencies) proto.Message { return d.expectedPosition() },
		},
		{
			name: "ListPositions",
			call: func(ctx context.Context, h *transport.Handler) (proto.Message, error) {
				return h.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: tripID})
			},
			expect: func(d *dependencies, err error) {
				d.lister.EXPECT().GetByTripId(gomock.Any(), uuid.MustParse(tripID)).Return([]position.Position{d.position}, err)
			},
			want: func(d *dependencies) proto.Message {
				return &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{d.expectedPosition()}}
			},
		},
	}
}

func TestMethods(t *testing.T) {
	for _, method := range methods() {
		t.Run(method.name, func(t *testing.T) {
			d := newDependencies(t)
			method.expect(d, nil)
			result, err := method.call(t.Context(), d.handler)
			if err != nil {
				t.Fatal(err)
			}
			if want := method.want(d); !proto.Equal(result, want) {
				t.Fatalf("response=%v, want %v", result, want)
			}
		})
	}
}

func TestMethodsMapErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		code codes.Code
	}{
		{"validation", validation.Error{Field: "price", Reason: "must be non negative"}, codes.InvalidArgument},
		{"not found", domain.ErrTripNotFound, codes.NotFound},
		{"completed", domain.ErrTripCompleted, codes.FailedPrecondition},
		{"busy", domain.ErrDriverBusy, codes.AlreadyExists},
		{"internal", errors.New("private database details"), codes.Internal},
	}
	for _, method := range methods() {
		for _, tt := range tests {
			t.Run(method.name+"/"+tt.name, func(t *testing.T) {
				d := newDependencies(t)
				method.expect(d, fmt.Errorf("usecase: %w", tt.err))
				_, err := method.call(t.Context(), d.handler)
				if code := status.Code(err); code != tt.code {
					t.Fatalf("code=%v, want %v: %v", code, tt.code, err)
				}
				if tt.code == codes.Internal && status.Convert(err).Message() != "internal error" {
					t.Fatalf("internal details leaked: %v", err)
				}
			})
		}
	}
}

func TestGetTripPassesContext(t *testing.T) {
	d := newDependencies(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d.getter.EXPECT().Get(ctx, uuid.MustParse(tripID)).Return(d.trip, nil)
	if _, err := d.handler.GetTrip(ctx, &tripv1.GetTripRequest{TripId: tripID}); err != nil {
		t.Fatal(err)
	}
}

func TestGRPCClient(t *testing.T) {
	d := newDependencies(t)
	for _, method := range methods() {
		method.expect(d, nil)
	}
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	tripv1.RegisterTripServiceServer(server, d.handler)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := listener.Close(); err != nil {
			t.Error(err)
		}
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///trip-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	client := tripv1.NewTripServiceClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := client.CreateTrip(ctx, createRequest()); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: tripID}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: tripID}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.AddPosition(ctx, d.addRequest()); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: tripID}); err != nil {
		t.Fatal(err)
	}
}
