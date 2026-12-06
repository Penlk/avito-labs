//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

type recordProducer interface {
	ProduceSync(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults
}
