package kafka_test

import (
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.uber.org/mock/gomock"

	"github.com/Penlk/avito-labs/internal/infra/kafka"
)

func TestConsumerGroupLag(t *testing.T) {
	failure := errors.New("broker unavailable")
	for _, test := range []struct {
		name      string
		commit    int64
		committed bool
		fetchErr  error
		endErr    error
		want      int64
		wantErr   error
	}{
		{name: "new group", fetchErr: kerr.GroupIDNotFound, want: 7},
		{name: "uncommitted partition", want: 7},
		{name: "committed", committed: true, commit: 7, want: 3},
		{name: "retained log start", committed: true, commit: 1, want: 7},
		{name: "no negative lag", committed: true, commit: 12, want: 0},
		{name: "fetch error", fetchErr: failure, wantErr: failure},
		{name: "partition error", endErr: failure, wantErr: failure},
	} {
		t.Run(test.name, func(t *testing.T) {
			admin := NewMocklagClient(gomock.NewController(t))
			admin.EXPECT().ListEndOffsets(gomock.Any(), testCommandsTopic).Return(kadm.ListedOffsets{
				testCommandsTopic: {0: {Topic: testCommandsTopic, Partition: 0, Offset: 10, Err: test.endErr}},
			}, nil)
			if test.endErr == nil {
				admin.EXPECT().ListStartOffsets(gomock.Any(), testCommandsTopic).Return(kadm.ListedOffsets{
					testCommandsTopic: {0: {Topic: testCommandsTopic, Partition: 0, Offset: 3}},
				}, nil)
				commits := make(kadm.OffsetResponses)
				if test.committed {
					commits.Add(kadm.OffsetResponse{Offset: kadm.Offset{Topic: testCommandsTopic, Partition: 0, At: test.commit}})
				}
				admin.EXPECT().FetchOffsets(gomock.Any(), "trip-service").Return(commits, test.fetchErr)
			}
			lag, err := kafka.NewLagReader(admin, testCommandsTopic, "trip-service", time.Second).Lag(t.Context())
			if !errors.Is(err, test.wantErr) || lag != test.want {
				t.Fatalf("lag=%d err=%v want=%d/%v", lag, err, test.want, test.wantErr)
			}
		})
	}
}
