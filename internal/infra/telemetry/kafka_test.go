package telemetry_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	"github.com/Penlk/avito-labs/internal/infra/telemetry"
)

const consumedMetricName = "tripgo.commands.consumed"

func TestKafkaMetricResults(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	metrics, err := telemetry.NewKafkaMetrics(provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range []string{"ok", "duplicate", "dlq"} {
		metrics.Consumed(t.Context(), result)
	}
	metrics.Published(t.Context(), "trip.events.v1", 250*time.Millisecond)
	events, err := telemetry.NewEvents(provider.Meter("test"), slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	events.PublishSucceeded(t.Context())
	events.PublishFailed(t.Context(), uuid.New(), errors.New("broker unavailable"))
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	for _, scope := range data.ScopeMetrics {
		for _, value := range scope.Metrics {
			switch value.Name {
			case "messaging.publish.duration":
				points := value.Data.(metricdata.Histogram[float64]).DataPoints
				if len(points) != 1 || points[0].Count != 1 || points[0].Sum != 0.25 {
					t.Fatalf("incorrect publish histogram: %+v", points)
				}
				topic, ok := points[0].Attributes.Value(attribute.Key("messaging.destination.name"))
				if !ok || topic.AsString() != "trip.events.v1" {
					t.Fatal("publish histogram lost its destination")
				}
				seen[value.Name] = true
			case consumedMetricName, "tripgo.events.published":
				points := value.Data.(metricdata.Sum[int64]).DataPoints
				want := map[string]bool{"ok": true, "error": true}
				if value.Name == consumedMetricName {
					want = map[string]bool{"ok": true, "duplicate": true, "dlq": true}
				}
				for _, point := range points {
					result, ok := point.Attributes.Value(attribute.Key("result"))
					if !ok || !want[result.AsString()] || point.Value != 1 {
						t.Fatalf("unexpected result counter: %+v", point)
					}
					delete(want, result.AsString())
				}
				if len(want) != 0 {
					t.Fatalf("missing counter results: %v", want)
				}
				seen[value.Name] = true
			}
		}
	}
	if len(seen) != 3 {
		t.Fatalf("missing Kafka instruments: %v", seen)
	}
}

func TestConsumerLagGaugeFailureDoesNotDropOtherMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	lag := NewMockconsumerLagReader(gomock.NewController(t))
	failure := errors.New("broker unavailable")
	lag.EXPECT().Lag(gomock.Any()).Return(int64(0), failure)
	var reported error
	previous := otel.GetErrorHandler()
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { reported = err }))
	t.Cleanup(func() { otel.SetErrorHandler(previous) })
	if err := telemetry.RegisterConsumerLag(provider.Meter("test"), lag); err != nil {
		t.Fatal(err)
	}
	metrics, err := telemetry.NewKafkaMetrics(provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	metrics.Consumed(t.Context(), "ok")
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil || !errors.Is(reported, failure) {
		t.Fatalf("unexpected gauge error handling: collect=%v reported=%v", err, reported)
	}
	seenCounter := false
	for _, scope := range data.ScopeMetrics {
		for _, value := range scope.Metrics {
			if value.Name == "tripgo.consumer.lag" && len(value.Data.(metricdata.Gauge[int64]).DataPoints) != 0 {
				t.Fatal("failed lag query was presented as zero lag")
			}
			if value.Name == consumedMetricName {
				seenCounter = true
			}
		}
	}
	if !seenCounter {
		t.Fatal("lag failure dropped the other metrics")
	}
}
