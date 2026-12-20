package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"health-service/internal/events"
	"health-service/internal/rabbitmq"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := runWarehouse(ctx); err != nil {
		log.Fatal(err)
	}
}

func runWarehouse(ctx context.Context) error {
	databaseURL := os.Getenv("WAREHOUSE_DATABASE_URL")
	rabbitURL := os.Getenv("RABBITMQ_URL")
	if databaseURL == "" || rabbitURL == "" {
		return fmt.Errorf("задай WAREHOUSE_DATABASE_URL и RABBITMQ_URL")
	}

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("открыть пул БД склада: %w", err)
	}
	defer pool.Close()

	pingCtx, cancelPing := context.WithTimeout(ctx, 5*time.Second)
	err = pool.Ping(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("проверить подключение к БД склада: %w", err)
	}

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		return fmt.Errorf("подключиться к RabbitMQ: %w", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("открыть канал склада: %w", err)
	}
	defer ch.Close()

	if err := ch.Qos(1, 0, false); err != nil {
		return fmt.Errorf("настроить получение команд склада: %w", err)
	}

	deliveries, err := ch.ConsumeWithContext(
		ctx, "warehouse.saga.commands", "warehouse-saga",
		false, false, false, false, nil,
	)
	if err != nil {
		return fmt.Errorf("подписаться на команды склада: %w", err)
	}

	for delivery := range deliveries {
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := processWarehouseCommand(attemptCtx, pool, conn, delivery.Body)
		cancel()

		if err == nil {
			if err := delivery.Ack(false); err != nil {
				return fmt.Errorf("подтвердить команды склада: %w", err)
			}
			continue
		}
		log.Printf("Ошибка обработки команды склада: %v", err)
		if errors.Is(err, errInvalidWarehouseCommand) {
			if err := delivery.Reject(false); err != nil {
				return fmt.Errorf("отклонить команду склада: %w", err)
			}
			continue
		}

		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}

		if err := delivery.Nack(false, true); err != nil {
			return fmt.Errorf("вернуть команду склада в очередь: %w", err)
		}
	}

	if ctx.Err() != nil {
		return nil
	}
	return fmt.Errorf("подписка на команды склада закрылась")
}

func processWarehouseCommand(
	ctx context.Context,
	pool *pgxpool.Pool,
	conn *amqp.Connection,
	body []byte,
) error {
	var header events.SagaHeader
	if err := json.Unmarshal(body, &header); err != nil {
		return fmt.Errorf("%w: %v", errInvalidWarehouseCommand, err)
	}
	if _, err := uuid.Parse(header.CommandID); err != nil ||
		len(header.CommandID) != 36 ||
		header.OrderID <= 0 ||
		header.Version != events.SagaVersion {
		return fmt.Errorf("%w: неверная версия или идентификатор", errInvalidWarehouseCommand)
	}

	result := events.SagaResult{SagaHeader: header}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()

	switch header.Type {
	case events.ReserveStock:
		var command events.ReserveStockCommand
		if err := decoder.Decode(&command); err != nil {
			return fmt.Errorf("%w: %v", errInvalidWarehouseCommand, err)
		}
		if command.ProductID <= 0 || command.Quantity <= 0 {
			return fmt.Errorf(
				"%w: product_id и quantity должны быть положительными",
				errInvalidWarehouseCommand,
			)
		}

		reserved, err := reserveStockInDB(ctx, pool, command)
		if err != nil {
			return err
		}
		result.Type = events.StockReserved
		if !reserved {
			result.Type = events.StockReservationDeclined
			result.Reason = "insufficient_stock"
		}

	case events.ReleaseStock:
		var command events.SagaHeader
		if err := decoder.Decode(&command); err != nil {
			return fmt.Errorf("%w: %v", errInvalidWarehouseCommand, err)
		}
		if err := releaseStockInDB(ctx, pool, command); err != nil {
			return err
		}
		result.Type = events.StockReleased

	default:
		return fmt.Errorf("%w: неизвестный тип %q", errInvalidWarehouseCommand, header.Type)
	}

	payload, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("собрать ответ склада: %w", err)
	}
	return rabbitmq.PublishJSON(ctx, conn, "otus.events", "saga.orders.results", payload)

}
