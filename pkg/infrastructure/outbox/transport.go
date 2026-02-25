package outbox

import (
	"context"

	"github.com/EvGeN1s/RP_Labs/pkg/infrastructure/amqp"
)

const (
	TransportName    = "domain"
	ExchangeName     = "domain_event_exchange"
	ExchangeKind     = "topic"
	QueueName        = "order_domain_event"
	RoutingKeyPrefix = "order."
	ContentType      = "app/json"
)

func NewOutboxTransport(producer amqp.Producer) Transport {
	return &outboxTransport{
		producer: producer,
	}
}

type outboxTransport struct {
	producer amqp.Producer
}

func (t *outboxTransport) HandleEvents(ctx context.Context, eventType, payload string) error {
	err := t.producer.Publish(ctx, amqp.Delivery{
		RoutingKey:  RoutingKeyPrefix + eventType,
		ContentType: ContentType,
		Type:        eventType,
		Body:        []byte(payload),
	})
	if err != nil {
		return err
	}

	return nil
}
