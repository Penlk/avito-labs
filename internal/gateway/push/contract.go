//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package push

import (
	"context"

	"google.golang.org/grpc"

	pushv1 "github.com/Penlk/avito-labs/internal/generated/push/v1"
)

type pushClient interface {
	SendPush(ctx context.Context, req *pushv1.SendPushRequest, opts ...grpc.CallOption) (*pushv1.SendPushResponse, error)
}

type tokenLimiter interface {
	Wait(ctx context.Context) error
}
