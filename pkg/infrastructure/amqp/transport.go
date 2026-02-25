package amqp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/google/uuid"
)

var errUnhandledDelivery = errors.New("unhandled delivery")

func NewAMQPTransport() AMQPTransport {
	return &amqpTransport{}
}

type AMQPTransport interface {
	Handler() Handler
}

type amqpTransport struct {
}

func (t *amqpTransport) Handler() Handler {
	return t.handle
}

func (t *amqpTransport) handle(ctx context.Context, delivery Delivery) error {
	switch delivery.Type {
	case OrderCreated{}.Type():
		var e OrderCreated
		err := json.Unmarshal(delivery.Body, &e)
		if err != nil {
			return err
		}
		fmt.Println("event = ", e)

		// TODO Добавить обарботку и обеспечить идемпотентность
	default:
		return errUnhandledDelivery
	}

	return nil
}

type OrderItemDTO struct {
	ProductID uuid.UUID `json:"product_id"`
	Count     int       `json:"count"`
}

type OrderCreated struct {
	OrderID    uuid.UUID      `json:"order_id"`
	CustomerID uuid.UUID      `json:"customer_id"`
	Items      []OrderItemDTO `json:"items"`
}

func (e OrderCreated) Type() string {
	return "OrderCreated"
}

type OrderPaid struct {
	OrderID     uuid.UUID `json:"order_id"`
	CustomerID  uuid.UUID `json:"customer_id"`
	TotalAmount float64   `json:"total_amount"`
}

func (e OrderPaid) Type() string {
	return "OrderPaid"
}
