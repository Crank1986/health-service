package rabbitmq

import (
	"context"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

// PublishJSON отправляет готовый JSON и проверяет, что брокер принял сообщение
// И отправ его хотя бы в одну очередь

func PublishJSON(
	ctx context.Context,
	conn *amqp.Connection,
	exchange, routingKey string,
	body []byte,
) error {
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("открыть канал публикации: %w", err)
	}
	// Закрываем канал при выходе из функции, включая выход по ошибке
	defer ch.Close()

	// Ждём, пока брокер включит режим подтверждения публикации
	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("включить подтверждения публикации: %w", err)
	}

	// Брокер возвращает обязательное сообщение, если для него нет очереди
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	confirmation, err := ch.PublishWithDeferredConfirmWithContext(
		ctx, exchange, routingKey, true, false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
	if err != nil {
		return fmt.Errorf("опубликовать сообщение с ключом %q: %w", routingKey, err)
	}

	confirmed, err := confirmation.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("дождаться подтверждения для %q: %w", routingKey, err)
	}
	if !confirmed {
		return fmt.Errorf("брокер отклонил публикацию с ключом %q", routingKey)
	}

	select {
	case returned, ok := <-returns:
		if !ok {
			return fmt.Errorf("канал возвратов RabbitMQ закрылся")
		}
		return fmt.Errorf("сообщение с ключом %q возвращено: %s", routingKey, returned.ReplyText)
	default:
		return nil
	}
}
