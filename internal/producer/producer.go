// created so that server has nothing to do with who our producer is only gets work done
package producer 
import (
	"context"

	"gafka/internal/event"
)

type Producer interface {
	Publish(ctx context.Context, e event.Event) error
	Close() error
}