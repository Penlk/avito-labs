package grpc

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
)

type Server struct {
	*grpc.Server
	health *health.Server
}

func NewServer(handler tripv1.TripServiceServer, interceptors ...grpc.UnaryServerInterceptor) *Server {
	server := grpc.NewServer(grpc.ChainUnaryInterceptor(interceptors...))
	tripv1.RegisterTripServiceServer(server, handler)
	probe := health.NewServer()
	probe.SetServingStatus("", healthv1.HealthCheckResponse_SERVING)
	probe.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, probe)
	reflection.Register(server)
	return &Server{Server: server, health: probe}
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.health.Shutdown()
	done := make(chan struct{})
	go func() {
		s.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.Stop()
		return fmt.Errorf("stop gRPC server: %w", ctx.Err())
	}
}
