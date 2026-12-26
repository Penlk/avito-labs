package grpc_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/test/bufconn"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	transport "github.com/Penlk/avito-labs/internal/grpc"
)

func startServer(t *testing.T, server *transport.Server) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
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
	conn, err := grpc.NewClient("passthrough:///trip-server",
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
	return conn
}

func TestHealthAndReflection(t *testing.T) {
	d := newDependencies(t)
	conn := startServer(t, transport.NewServer(d.handler))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, service := range []string{"", tripv1.TripService_ServiceDesc.ServiceName} {
		result, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{Service: service})
		if err != nil || result.GetStatus() != healthv1.HealthCheckResponse_SERVING {
			t.Fatalf("health for %q: response=%v err=%v", service, result, err)
		}
	}
	stream, err := reflectionv1.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&reflectionv1.ServerReflectionRequest{
		MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{ListServices: ""},
	}); err != nil {
		t.Fatal(err)
	}
	result, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, service := range result.GetListServicesResponse().GetService() {
		found = found || service.Name == tripv1.TripService_ServiceDesc.ServiceName
	}
	if !found {
		t.Fatalf("TripService missing from reflection: %v", result)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
}

func TestShutdownDrainsActiveRPC(t *testing.T) {
	d := newDependencies(t)
	entered, release := make(chan struct{}), make(chan struct{})
	d.getter.EXPECT().Get(gomock.Any(), uuid.MustParse(tripID)).DoAndReturn(
		func(ctx context.Context, _ uuid.UUID) (domain.Trip, error) {
			close(entered)
			select {
			case <-release:
				return d.trip, nil
			case <-ctx.Done():
				return domain.Trip{}, ctx.Err()
			}
		})
	server := transport.NewServer(d.handler)
	conn := startServer(t, server)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	watch, err := healthv1.NewHealthClient(conn).Watch(watchCtx, &healthv1.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := watch.Recv(); err != nil {
		t.Fatal(err)
	}
	called := make(chan error, 1)
	go func() {
		_, err := tripv1.NewTripServiceClient(conn).GetTrip(ctx, &tripv1.GetTripRequest{TripId: tripID})
		called <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stopped := make(chan error, 1)
	go func() { stopped <- server.Shutdown(ctx) }()
	probe, err := watch.Recv()
	if err != nil || probe.GetStatus() != healthv1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("shutdown health=%v err=%v", probe, err)
	}
	cancelWatch()
	select {
	case err := <-stopped:
		t.Fatalf("shutdown returned before the active call completed: %v", err)
	default:
	}
	close(release)
	if err := <-called; err != nil {
		t.Fatalf("active call was interrupted: %v", err)
	}
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
}

func TestShutdownDeadlineCancelsActiveRPC(t *testing.T) {
	d := newDependencies(t)
	entered, finished := make(chan struct{}), make(chan struct{})
	d.getter.EXPECT().Get(gomock.Any(), uuid.MustParse(tripID)).DoAndReturn(
		func(ctx context.Context, _ uuid.UUID) (domain.Trip, error) {
			close(entered)
			<-ctx.Done()
			close(finished)
			return domain.Trip{}, ctx.Err()
		})
	server := transport.NewServer(d.handler)
	conn := startServer(t, server)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	called := make(chan error, 1)
	go func() {
		_, err := tripv1.NewTripServiceClient(conn).GetTrip(ctx, &tripv1.GetTripRequest{TripId: tripID})
		called <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	shutdownCtx, stop := context.WithDeadline(ctx, time.Time{})
	defer stop()
	if err := server.Shutdown(shutdownCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown error=%v, want deadline exceeded", err)
	}
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("active handler was not canceled")
	}
	if err := <-called; err == nil {
		t.Fatal("expected active call to fail on forced shutdown")
	}
}
