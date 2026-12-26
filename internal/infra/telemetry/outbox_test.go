package telemetry_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	domain "github.com/Penlk/avito-labs/internal/domain/outbox"
	"github.com/Penlk/avito-labs/internal/infra/telemetry"
)

func TestOutboxMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	stats := NewMockoutboxStats(gomock.NewController(t))
	stats.EXPECT().Stats(gomock.Any()).Return(int64(2), 30.0, nil)
	meter := provider.Meter("test")
	events, err := telemetry.NewEvents(meter, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	observer, err := telemetry.NewOutboxMetrics(meter, stats, events)
	if err != nil {
		t.Fatal(err)
	}
	observer.Published(t.Context(), domain.Event{}, nil)
	observer.Published(t.Context(), domain.Event{}, errors.New("broker unavailable"))
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, scope := range data.ScopeMetrics {
		for _, value := range scope.Metrics {
			switch value.Name {
			case "tripgo.outbox.pending":
				if points := value.Data.(metricdata.Gauge[int64]).DataPoints; len(points) != 1 || points[0].Value != 2 {
					t.Fatalf("pending: %v", points)
				}
			case "tripgo.outbox.age":
				if points := value.Data.(metricdata.Gauge[float64]).DataPoints; len(points) != 1 || points[0].Value != 30 {
					t.Fatalf("age: %v", points)
				}
			case "tripgo.outbox.published":
				counts := map[string]int64{}
				for _, point := range value.Data.(metricdata.Sum[int64]).DataPoints {
					result, _ := point.Attributes.Value(attribute.Key("result"))
					counts[result.AsString()] = point.Value
				}
				if len(counts) != 2 || counts["ok"] != 1 || counts["error"] != 1 {
					t.Fatalf("published: %v", counts)
				}
			default:
				continue
			}
			seen[value.Name] = true
		}
	}
	if len(seen) != 3 {
		t.Fatalf("missing metrics: %v", seen)
	}
}
