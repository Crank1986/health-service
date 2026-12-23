package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"health-service/internal/events"
	"health-service/internal/rabbitmq"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

// decodeChargePayment проверяет команду перед обращением к базе
func decodeChargePayment(body []byte) (events.ChargePaymentCommand, error) {
	var command events.ChargePaymentCommand

	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&command); err != nil {
		return events.ChargePaymentCommand{}, fmt.Errorf("прочитать ChargePayment: %w", err)
	}

	// После объекта допустим конец сообщения
	if decoder.Decode(new(any)) != io.EOF {
		return events.ChargePaymentCommand{}, fmt.Errorf("ожидается один JSON-объект ChargePayment")
	}

	if command.Type != events.ChargePayment || command.Version != events.SagaVersion {
		return events.ChargePaymentCommand{}, fmt.Errorf("неподдерживаемый тип или версия команды оплаты")
	}

	if !eventIDPattern.MatchString(command.CommandID) {
		return events.ChargePaymentCommand{}, fmt.Errorf("command_id должен быть UUID")
	}

	if command.OrderID <= 0 || command.UserID <= 0 || command.Amount <= 0 {
		return events.ChargePaymentCommand{}, fmt.Errorf("order_id, user_id и amount должны быть положительными")
	}

	return command, nil
}

// chargeSagaPayment выполняет списание и формирует ответ оркестартору
func chargeSagaPayment(
	ctx context.Context,
	pool *pgxpool.Pool,
	command events.ChargePaymentCommand,
) (events.SagaResult, error) {
	// На повторе транзакция вернёт сохранённый результат по ID заказа
	payment, err := payOrderInDB(
		ctx, pool, command.OrderID, command.UserID, command.Amount, command.CommandID,
	)
	if err != nil {
		return events.SagaResult{}, err
	}

	if !payment.SourceMatches {
		return events.SagaResult{}, fmt.Errorf(
			"%w: оплата заказа  %d сохранена с другим command_id",
			errInvalidSagaCommand, command.OrderID,
		)
	}

	// Копируем ID заказа и команды, чтобы оркестратор узнал ожидаемый шаг
	result := events.SagaResult{SagaHeader: command.SagaHeader}
	if payment.Paid {
		result.Type = events.PaymentCharged
	} else {
		result.Type = events.PaymentDeclined
		result.Reason = "insufficient_funds"
	}
	return result, nil
}

var errInvalidSagaCommand = errors.New("некорректная команда саги")

// processBillingSagaCommand выполняет команды и публикует её результат
func processBillingSagaCommand(
	ctx context.Context,
	pool *pgxpool.Pool,
	conn *amqp.Connection,
	body []byte,
) error {
	// Сначала читаем тип, чтобы выбрать обработчик команды
	var header events.SagaHeader
	if err := json.Unmarshal(body, &header); err != nil {
		return fmt.Errorf("%w: %v", errInvalidSagaCommand, err)
	}

	var result events.SagaResult
	switch header.Type {
	case events.ChargePayment:
		command, err := decodeChargePayment(body)
		if err != nil {
			return fmt.Errorf("%w: %v", errInvalidSagaCommand, err)
		}

		charged, err := chargeSagaPayment(ctx, pool, command)
		if err != nil {
			return err
		}
		result = charged
	case events.RefundPayment:
		//Для возврата достаточно полей общего заголовка
		// Повторно декодируем его со строгой проверкой полей
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.DisallowUnknownFields()

		if err := decoder.Decode(&header); err != nil {
			return fmt.Errorf("%w: %v", errInvalidSagaCommand, err)
		}

		// Проверяем версию протокола и идентификаторы
		if header.Version != events.SagaVersion ||
			header.OrderID <= 0 ||
			!eventIDPattern.MatchString(header.CommandID) {
			return fmt.Errorf(
				"%w: некорректные параметры RefundPayment",
				errInvalidSagaCommand,
			)
		}

		// Выполняем компенсацию ранее проведённого платежа
		err := refundPaymentInDB(
			ctx, pool, header.OrderID, header.CommandID,
		)
		if err != nil {
			return err
		}

		// Возвращаем оркестратору подтверждение возврата денег
		result = events.SagaResult{SagaHeader: header}
		result.Type = events.PaymentRefunded

	default:
		return fmt.Errorf("%w: неизвестный тип %q", errInvalidSagaCommand, header.Type)
	}

	payload, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("собрать результат саги: %w", err)
	}
	return rabbitmq.PublishJSON(ctx, conn, "otus.events", "saga.orders.results", payload)
}

// runBillingSaga читает команды на отдельно канале с ручным подтверждением
func runBillingSaga(ctx context.Context, pool *pgxpool.Pool, conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("открыть канал команд саги: %w", err)
	}
	defer ch.Close()

	// Получаем по одной неподтверждённой команде за раз
	if err := ch.Qos(1, 0, false); err != nil {
		return fmt.Errorf("настроить получение команд саги: %w", err)
	}

	deliveries, err := ch.ConsumeWithContext(
		ctx, "billing.saga.commands", "billing-saga", false, false, false, false, nil,
	)
	if err != nil {
		return fmt.Errorf("подписаться на команды саги: %w", err)
	}

	for delivery := range deliveries {
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := processBillingSagaCommand(attemptCtx, pool, conn, delivery.Body)
		cancel()

		if err == nil {
			// Подтверждаем команду после подтверждённой публикации результата
			if err := delivery.Ack(false); err != nil {
				return fmt.Errorf("подтвердить команду саги: %w", err)
			}
			continue
		}

		fmt.Println("Ошибка обработки команды саги:", err)
		if errors.Is(err, errInvalidSagaCommand) {
			if err := delivery.Reject(false); err != nil {
				return fmt.Errorf("отклонить команду саги: %w", err)
			}
			continue
		}

		// После сбоя БД или публикации даём системе время восстановиться
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}

		if err := delivery.Nack(false, true); err != nil {
			return fmt.Errorf("вернуть команду саги в очередь: %w", err)
		}
	}

	if ctx.Err() != nil {
		return nil
	}
	return fmt.Errorf("подписка на команды саги закрылась")

}
