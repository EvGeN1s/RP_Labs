package outbox

import (
	"context"
	"fmt"
	"github.com/jmoiron/sqlx"
)

func NewEventDispatcher[E Event](
	appID string,
	transportName string,
	serializer EventSerializer[E],
	uow sqlx.DB,
) EventDispatcher[E] {
	if transportName == "" {
		panic("transport name cannot be empty")
	}

	return &eventDispatcher[E]{
		appID:         appID,
		transportName: transportName,
		serializer:    serializer,
		uow:           uow,
	}
}

type eventDispatcher[E Event] struct {
	appID         string
	transportName string
	serializer    EventSerializer[E]
	uow           sqlx.DB
}

func (d *eventDispatcher[E]) Dispatch(ctx context.Context, event E) error {
	msg, err := d.serializer.Serialize(event)
	if err != nil {
		return err
	}

	// TODO доработать хранение в БД

	return d.append(ctx, storedEvent{
		CorrelationID: "ID",
		EventType:     event.Type(),
		Payload:       msg,
	})
}

func (d *eventDispatcher[E]) append(ctx context.Context, event storedEvent) (err error) {

	query := fmt.Sprintf(
		"INSERT INTO outbox_%s_event (correlation_id, event_type, payload) VALUES (?, ?, ?)",
		d.transportName,
	)
	_, err = d.uow.ExecContext(
		ctx,
		query,
		event.CorrelationID, event.EventType, event.Payload,
	)
	return err
}

type storedEvent struct {
	EventID       uint64 `db:"event_id"`
	CorrelationID string `db:"correlation_id"`
	EventType     string `db:"event_type"`
	Payload       string `db:"payload"`
}
