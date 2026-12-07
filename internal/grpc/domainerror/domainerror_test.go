package domainerror_test

import (
	"errors"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/domain/validation"
	"github.com/Penlk/avito-labs/internal/grpc/domainerror"
)

func TestStatusReturnsNilOnSuccess(t *testing.T) {
	if err := domainerror.Status(nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestStatusKeepsOriginalErrorForLogs(t *testing.T) {
	cause := errors.New("private database details")
	mapped := domainerror.Status(cause)
	if !errors.Is(mapped, cause) || domainerror.Original(fmt.Errorf("handler: %w", mapped)) != cause {
		t.Fatal("original error was not preserved")
	}
	if got := status.Convert(mapped).Message(); got != "internal error" {
		t.Fatalf("internal details leaked: %q", got)
	}
}

func TestStatusMapsWrappedDomainErrors(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		code    codes.Code
		message string
	}{
		{"not found", domain.ErrTripNotFound, codes.NotFound, "trip not found"},
		{"completed", domain.ErrTripCompleted, codes.FailedPrecondition, "trip already completed"},
		{"busy", domain.ErrDriverBusy, codes.AlreadyExists, "driver already has an active trip"},
		{
			"validation",
			validation.Error{Field: "price", Reason: "must be positive"},
			codes.InvalidArgument,
			"price: must be positive",
		},
		{"internal", errors.New("private database details"), codes.Internal, "internal error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := domainerror.Status(fmt.Errorf("usecase: %w", tt.err))
			result, ok := status.FromError(err)
			if !ok {
				t.Fatalf("expected gRPC status, got %v", err)
			}
			if result.Code() != tt.code || result.Message() != tt.message {
				t.Fatalf("unexpected status: code=%v message=%q", result.Code(), result.Message())
			}
		})
	}
}
