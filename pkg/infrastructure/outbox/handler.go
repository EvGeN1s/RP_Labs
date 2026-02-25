package outbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/jmoiron/sqlx"
	"time"
)

type Transport interface {
	HandleEvents(ctx context.Context, eventType, payload string) error
}

type Handler interface {
	Start(ctx context.Context) error
}

type EventHandlerConfig struct {
	TransportName string
	Transport     Transport

	BatchSize    *uint
	SendInterval *time.Duration
	LockTimeout  *time.Duration
}

func NewEventHandler(config EventHandlerConfig) Handler {
	if config.TransportName == "" {
		panic("transport name cannot be empty")
	}
	if config.BatchSize == nil {
		config.BatchSize = ToPtr(uint(1000))
	}
	if config.SendInterval == nil {
		config.SendInterval = ToPtr(10 * time.Second)
	}
	if config.LockTimeout == nil {
		config.LockTimeout = ToPtr(time.Minute)
	}

	return &handler{
		transportName: config.TransportName,
		transport:     config.Transport,
		batchSize:     *config.BatchSize,
		sendInterval:  *config.SendInterval,
	}
}

type handler struct {
	transportName string
	transport     Transport
	batchSize     uint
	*sqlx.DB

	sendInterval time.Duration
}

func (h handler) Start(ctx context.Context) error {
	needRetry := make(chan bool, 1)
	defer close(needRetry)

	select {
	case needRetry <- true:
	default:
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(h.sendInterval):
		case <-needRetry:
		}

		sendCtx, cancel := context.WithCancel(context.Background())
		err := h.sendEvents(sendCtx, needRetry)
		cancel()
		if err != nil {
			return err
		}
	}
}

func (h handler) sendEvents(ctx context.Context, needRetry chan bool) error {
	conn, err := h.Connx(ctx)
	if err != nil {
		return err
	}

	lastTrackedEvent, err := h.lastTrackedEvent(ctx, conn)
	if err != nil {
		return err
	}

	commitedEvents, err := h.unhandledEvents(ctx, conn, lastTrackedEvent, false)
	if err != nil {
		return err
	}
	if len(commitedEvents) == 0 {
		return nil
	}

	uncommitedEvents, err := h.unhandledEvents(ctx, conn, lastTrackedEvent, true)
	if err != nil {
		return err
	}

	select {
	case needRetry <- len(uncommitedEvents) > 0 || uint(len(commitedEvents)) == h.batchSize:
	default:
	}

	var handleErr error
	for i := 0; i < len(commitedEvents); i++ {
		if uncommitedEvents[i].EventID != commitedEvents[i].EventID {
			break
		}

		// TODO Добваить работу с идемпотетностью
		handleErr = h.transport.HandleEvents(
			ctx,
			commitedEvents[i].EventType,
			commitedEvents[i].Payload,
		)
		if handleErr != nil {

			break
		}

		err = h.trackLastHandledEvent(ctx, conn, commitedEvents[i].EventID)
		if err != nil {
			return err
		}
	}

	return nil
}

func (h handler) lastTrackedEvent(ctx context.Context, client *sqlx.Conn) (uint64, error) {
	var lastEventID uint64
	// TODO Необходимо написать запрос на получение данных из БД

	err := client.GetContext(ctx, &lastEventID, fmt.Sprintf(``, h.transportName))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, err
	}
	return lastEventID, nil
}

func (h handler) unhandledEvents(ctx context.Context, conn *sqlx.Conn, lastTracked uint64, includeUncommited bool) ([]storedEvent, error) {
	var (
		err error
		tx  *sql.Tx
	)
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		} else {
			_ = tx.Commit()
		}
	}()

	if includeUncommited {
		tx, err = conn.BeginTx(ctx, &sql.TxOptions{
			Isolation: sql.LevelReadUncommitted,
			ReadOnly:  true,
		})
		if err != nil {
			return nil, err
		}
	}

	// TODO Написать запрос на получние

	var events []storedEvent
	err = conn.SelectContext(ctx, &events, fmt.Sprintf(``, h.transportName, h.batchSize), lastTracked)
	if err != nil {
		return nil, err
	}

	return events, nil
}

func (h handler) trackLastHandledEvent(ctx context.Context, client *sqlx.Conn, lastHandledEvent uint64) error {
	// TODO Написать запрос на сохранение последних событий

	return nil
}

func (h handler) lockName() string {
	return fmt.Sprintf("outbox_%s_handler", h.transportName)
}

func ToPtr[T any](v T) *T {
	return &v
}
