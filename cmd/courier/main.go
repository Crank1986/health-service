package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

	if err := runCourier(ctx); err != nil {
		log.Fatal(err)
	}
}

func runCourier(ctx context.Context) error {
	databaseURL := os.Getenv("COURIER_DATABASE_URL")
	rabbitURL := os.Getenv("RABBITMQ_URL")
	if databaseURL == "" || rabbitURL == "" {
		return fmt.Errorf("задай COURIER_DATABASE_URL и RABBITMQ_URL")
	}

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("открыть пул БД сервиса курьеров: %w", err)
	}
	defer pool.Close()

	pingCtx, cancelPing := context.WithTimeout(ctx, 5*time.Second)
	err = pool.Ping(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("проверить подключение к БД сервиса курьеров: %w", err)
	}

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		return fmt.Errorf("подключиться к RabbitMQ: %w", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("открыть канал сервиса курьеров: %w", err)
	}
	defer ch.Close()

	if err := ch.Qos(1, 0, false); err != nil {
		return fmt.Errorf("настроить получение команд сервиса курьеров: %w", err)
	}

	deliveries, err := ch.ConsumeWithContext(
		ctx, "courier.saga.commands", "courier-saga",
		false, false, false, false, nil,
	)
	if err != nil {
		return fmt.Errorf("подписаться на команды сервиса курьеров: %w", err)
	}

	for delivery := range deliveries {
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := processCourierCommand(attemptCtx, pool, conn, delivery.Body)
		cancel()

		if err == nil {
			if err := delivery.Ack(false); err != nil {
				return fmt.Errorf("подтвердить команду сервиса курьеров: %w", err)
			}
			continue
		}
		log.Printf("Ошибка обработки команды сервиса курьеров: %v", err)
		if errors.Is(err, errInvalidCourierCommand) {
			if err := delivery.Reject(false); err != nil {
				return fmt.Errorf("отклонить команду сервиса курьеров: %w", err)
			}
			continue
		}

		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}

		if err := delivery.Nack(false, true); err != nil {
			return fmt.Errorf("вернуть команду сервиса курьеров в очередь: %w", err)
		}
	}

	if ctx.Err() != nil {
		return nil
	}
	return fmt.Errorf("подписка на команды сервиса курьеров закрылась")
}

func processCourierCommand(
	ctx context.Context,
	pool *pgxpool.Pool,
	conn *amqp.Connection,
	body []byte,
) error {
	var command events.ReserveCourierCommand
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&command); err != nil {
		return fmt.Errorf("%w: %v", errInvalidCourierCommand, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("%w: ожидается один JSON-объект", errInvalidCourierCommand)
	}
	if _, err := uuid.Parse(command.CommandID); err != nil ||
		len(command.CommandID) != 36 ||
		command.Type != events.ReserveCourier ||
		command.Version != events.SagaVersion ||
		command.OrderID <= 0 ||
		command.SlotID <= 0 {
		return fmt.Errorf("%w: неверные параметры ReserveCourier", errInvalidCourierCommand)
	}

	reserved, err := reserveCourierInDB(ctx, pool, command)
	if err != nil {
		return err
	}

	result := events.SagaResult{SagaHeader: command.SagaHeader}
	result.Type = events.CourierReserved
	if !reserved {
		result.Type = events.CourierReservationDeclined
		result.Reason = "courier_slot_unavailable"
	}

	payload, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("собрать ответ сервиса курьеров: %w", err)
	}
	return rabbitmq.PublishJSON(ctx, conn, "otus.events", "saga.orders.results", payload)
}
