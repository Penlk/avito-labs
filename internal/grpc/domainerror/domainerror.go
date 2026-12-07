package domainerror

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/domain/validation"
)

func Status(err error) error {
	if err == nil {
		return nil
	}
	return &mappedError{cause: err, status: mapError(err)}
}

func mapError(err error) *status.Status {
	var validationErr validation.Error
	if errors.As(err, &validationErr) {
		return status.New(codes.InvalidArgument, validationErr.Error())
	}

	switch {
	case errors.Is(err, domain.ErrTripNotFound):
		return status.New(codes.NotFound, domain.ErrTripNotFound.Error())
	case errors.Is(err, domain.ErrTripCompleted):
		return status.New(codes.FailedPrecondition, domain.ErrTripCompleted.Error())
	case errors.Is(err, domain.ErrDriverBusy):
		return status.New(codes.AlreadyExists, domain.ErrDriverBusy.Error())
	default:
		return status.New(codes.Internal, "internal error")
	}
}

type mappedError struct {
	cause  error
	status *status.Status
}

func (e *mappedError) Error() string { return e.status.Err().Error() }

func (e *mappedError) Unwrap() error { return e.cause }

func (e *mappedError) GRPCStatus() *status.Status { return e.status }

// Original preserves diagnostics for server logs without exposing them in the gRPC status.
func Original(err error) error {
	var mapped *mappedError
	if errors.As(err, &mapped) {
		return mapped.cause
	}
	return err
}
