//go:build integration

package push_test

import (
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Penlk/avito-labs/internal/gateway/push"
	pushv1 "github.com/Penlk/avito-labs/internal/generated/push/v1"
)

func TestPushServiceIntegration(t *testing.T) {
	address := os.Getenv("PUSH_GRPC_ADDR")
	if address == "" {
		t.Fatal("PUSH_GRPC_ADDR is required: load .env from tripgoctl")
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	gateway := push.NewGateway(pushv1.NewPushServiceClient(conn), 3*time.Second)
	req := push.NewRequest(uuid.NewString(), uuid.NewString(), push.Data{TripId: uuid.New()})
	result, err := gateway.Push(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if result.MessageId == "" || result.AcceptedAt.IsZero() {
		t.Fatalf("incomplete PushService response: %+v", result)
	}
}
