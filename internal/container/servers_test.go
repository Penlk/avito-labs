package container

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"

	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	grpctransport "github.com/Penlk/avito-labs/internal/grpc"
)

func servingContainer(t *testing.T) *Container {
	t.Helper()
	grpcListener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	app := &Container{
		Server: &http.Server{Addr: "127.0.0.1:0", ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(
			func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })},
		GRPCServer:   grpctransport.NewServer(&tripv1.UnimplementedTripServiceServer{}),
		grpcListener: grpcListener,
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		if err := app.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return app
}

func TestServeHTTPAndGRPC(t *testing.T) {
	app := servingContainer(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	listening := make(chan string, 1)
	app.Server.BaseContext = func(listener net.Listener) context.Context {
		listening <- listener.Addr().String()
		return ctx
	}
	served := make(chan error, 1)
	go func() { served <- app.Serve(ctx) }()
	var address string
	select {
	case address = <-listening:
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP server did not start")
	}
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("HTTP status=%d", resp.StatusCode)
	}
	conn, err := grpc.NewClient(app.grpcListener.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()
	probeCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	probe, err := healthv1.NewHealthClient(conn).Check(probeCtx, &healthv1.HealthCheckRequest{})
	if err != nil || probe.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("health=%v err=%v", probe, err)
	}
	cancel()
	if err := <-served; err != nil {
		t.Fatal(err)
	}
	shutdownCtx, finish := context.WithTimeout(t.Context(), 5*time.Second)
	defer finish()
	if err := app.Close(shutdownCtx); err != nil {
		t.Fatal(err)
	}
}

func TestServeReturnsListenerFailure(t *testing.T) {
	for _, protocol := range []string{"HTTP", "gRPC"} {
		t.Run(protocol, func(t *testing.T) {
			app := servingContainer(t)
			if protocol == "HTTP" {
				occupied, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := occupied.Close(); err != nil {
						t.Error(err)
					}
				})
				app.Server.Addr = occupied.Addr().String()
			} else if err := app.grpcListener.Close(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			err := app.Serve(ctx)
			if err == nil || !strings.Contains(err.Error(), "serve "+protocol) {
				t.Fatalf("unexpected server error: %v", err)
			}
		})
	}
}

func TestCloseBeforeServeReleasesGRPCListener(t *testing.T) {
	app := servingContainer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := app.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := app.grpcListener.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("listener was not closed: %v", err)
	}
}
