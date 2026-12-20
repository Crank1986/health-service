package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"health-service/internal/events"
	"health-service/internal/rabbitmq"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

func publishNextSagaCommand(
	ctx context.Context,
	pool *pgxpool.Pool,
	conn *amqp.Connection,
) (bool, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("начать чтение outbox: %w", err)
	}
	defer tx.Rollback(ctx)

	var commandID, routingKey, body string
	err = tx.QueryRow(ctx, `
		SELECT command_id::text, routing_key, body::text
		FROM order_saga_outbox
		ORDER BY created_at, command_id
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`).Scan(&commandID, &routingKey, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("прочитать команду из outbox: %w", err)
	}

	if err := rabbitmq.PublishJSON(ctx, conn, "otus.events", routingKey, []byte(body)); err != nil {
		return false, err
	}

	_, err = tx.Exec(ctx, `
		DELETE FROM order_saga_outbox WHERE command_id = $1::text::uuid
	`, commandID)
	if err != nil {
		return false, fmt.Errorf("удалить отправленную команду из outbox: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("зафиксировать отправку команды: %w", err)
	}

	return true, nil
}

func runSagaOutbox(ctx context.Context, pool *pgxpool.Pool, conn *amqp.Connection) {
	for ctx.Err() == nil {
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		sent, err := publishNextSagaCommand(attemptCtx, pool, conn)
		cancel()

		if err != nil && ctx.Err() == nil {
			fmt.Println("не удалось отправить команду саги:", err)
		}
		if sent {
			continue
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func processSagaResult(ctx context.Context, pool *pgxpool.Pool, body []byte) error {
	var result events.SagaResult
	if err := json.Unmarshal(body, &result); err != nil {
		return fmt.Errorf("%w: %v", errInvalidSagaResult, err)
	}
	if _, err := uuid.Parse(result.CommandID); err != nil ||
		len(result.CommandID) != 36 ||
		result.Version != events.SagaVersion ||
		result.OrderID <= 0 ||
		result.Type == "" {
		return fmt.Errorf("%w: неверные поля ответа", errInvalidSagaResult)
	}
	return applySagaResult(ctx, pool, result)
}

func runSagaResults(ctx context.Context, pool *pgxpool.Pool, conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("открыть канал результатов саги: %w", err)
	}
	defer ch.Close()

	if err := ch.Qos(1, 0, false); err != nil {
		return fmt.Errorf("настроить получение резульататов саги: %w", err)
	}
	deliveries, err := ch.ConsumeWithContext(
		ctx, "orders.saga.results", "orders-saga",
		false, false, false, false, nil,
	)
	if err != nil {
		return fmt.Errorf("подписаться на результаты саги: %w", err)
	}

	for delivery := range deliveries {
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := processSagaResult(attemptCtx, pool, delivery.Body)
		cancel()

		if err == nil {
			if err := delivery.Ack(false); err != nil {
				return fmt.Errorf("подтвердить результат саги: %w", err)
			}
			continue
		}

		fmt.Println("Ошибка обработки результата саги:", err)
		if errors.Is(err, errInvalidSagaResult) {
			if err := delivery.Reject(false); err != nil {
				return fmt.Errorf("отклонить результат саги: %w", err)
			}
			continue
		}

		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
		if err := delivery.Nack(false, true); err != nil {
			return fmt.Errorf("вернуть результат саги в очередь: %w", err)
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	return fmt.Errorf("подписка на результаты саги закрылась")
}
