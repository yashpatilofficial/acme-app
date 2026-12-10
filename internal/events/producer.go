package events

import (
	"context"
	"encoding/json"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yashpatilofficial/acme-app/internal/store"
)

// Producer publishes item events; it implements httpapi.Publisher.
type Producer struct {
	Client   *kgo.Client
	Producer string // service@version
}

func (p *Producer) PublishItemCreated(ctx context.Context, it store.Item) error {
	b, err := json.Marshal(ItemCreated{
		SchemaVersion: SchemaVersion,
		ID:            it.ID,
		Name:          it.Name,
		Quantity:      it.Quantity,
		CreatedAt:     it.CreatedAt,
		Producer:      p.Producer,
	})
	if err != nil {
		return err
	}
	// Keyed by id so all events for one item land on one partition, in order.
	rec := &kgo.Record{Topic: TopicItemCreated, Key: []byte(strconv.FormatInt(it.ID, 10)), Value: b}
	return p.Client.ProduceSync(ctx, rec).FirstErr()
}
