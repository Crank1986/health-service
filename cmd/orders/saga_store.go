package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"health-service/internal/events"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var errInvalidSagaResult = errors.New("некорректный результат шага саги")

type sagaOrderData struct {
	orderID   int64
	userID    int64
	price     int64
	productID int64
	quantity  int64
	slotID    int64
}

func enqueueSagaCommand(
	ctx context.Context,
	tx pgx.Tx,
	data sagaOrderData,
	phase sagaPhase,
) (string, error) {
	if phase == sagaCompleted || phase == sagaRejected {
		return "", nil
	}

	id, err := uuid.NewRandom()
	if err != nil {
		return "", fmt.Errorf("создать UUID команды: %w", err)
	}

	header := events.SagaHeader{
		Version:   events.SagaVersion,
		CommandID: id.String(),
		OrderID:   data.orderID,
	}

	var routingKey string
	var command any
	switch phase {
	case sagaAwaitingPayment:
		header.Type = events.ChargePayment
		routingKey = "saga.billing.commands"
		command = events.ChargePaymentCommand{
			SagaHeader: header,
			UserID:     data.userID,
			Amount:     data.price,
		}
	case sagaAwaitingStock:
		header.Type = events.ReserveStock
		routingKey = "saga.warehouse.commands"
		command = events.ReserveStockCommand{
			SagaHeader: header,
			ProductID:  data.productID,
			Quantity:   data.quantity,
		}
	case sagaAwaitingCourier:
		header.Type = events.ReserveCourier
		routingKey = "saga.courier.commands"
		command = events.ReserveCourierCommand{
			SagaHeader: header,
			SlotID:     data.slotID,
		}
	case sagaAwaitingStockRelease:
		header.Type = events.ReleaseStock
		routingKey = "saga.warehouse.commands"
		command = header
	case sagaAwaitingRefund:
		header.Type = events.RefundPayment
		routingKey = "saga.billing.commands"
		command = header
	default:
		return "", fmt.Errorf("неизвестный этап саги %q", phase)
	}

	body, err := json.Marshal(command)
	if err != nil {
		return "", fmt.Errorf("собрать команду %s: %w", header.Type, err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO order_saga_outbox (command_id, order_id, routing_key, body)
		VALUES ($1::text::uuid, $2, $3, $4::text::jsonb)
	`, header.CommandID, data.orderID, routingKey, string(body))
	if err != nil {
		return "", fmt.Errorf("сохранить команду %s: %w", header.Type, err)
	}

	return header.CommandID, nil
}

func applySagaResult(
	ctx context.Context,
	pool *pgxpool.Pool,
	result events.SagaResult,
) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("начать транзакцию саги: %w", err)
	}
	defer tx.Rollback(ctx)

	data := sagaOrderData{orderID: result.OrderID}
	var phase string
	var expected bool

	// Блокируем состояние саги, чтобы два ответа не продвинули её одновременно
	err = tx.QueryRow(ctx, `
		SELECT s.phase, o.user_id, o.price, s.product_id, s.quantity, s.slot_id,
			COALESCE(s.expected_command_id = $2::text::uuid, false)
		FROM order_sagas AS s
		JOIN orders AS o ON o.id = s.order_id
		WHERE s.order_id = $1
		FOR UPDATE OF s
	`, result.OrderID, result.CommandID).Scan(
		&phase, &data.userID, &data.price, &data.productID,
		&data.quantity, &data.slotID, &expected,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("прочитать состояние саги: %w", err)
	}

	if !expected {
		return nil
	}

	transition, err := decideSagaTransition(sagaPhase(phase), result.Type)
	if err != nil {
		return fmt.Errorf("%w: %v", errInvalidSagaResult, err)
	}

	nextCommandID, err := enqueueSagaCommand(ctx, tx, data, transition.nextPhase)
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx, `
		UPDATE order_sagas
		SET phase = $2,
			expected_command_id = NULLIF($3::text, '')::uuid,
			decline_reason = COALESCE(NULLIF($4::text, ''), decline_reason)
		WHERE order_id = $1
	`, result.OrderID, string(transition.nextPhase), nextCommandID, transition.declineReason)
	if err != nil {
		return fmt.Errorf("сохранить этап саги: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("зафиксировать переход саги: %w", err)
	}
	return nil

}
