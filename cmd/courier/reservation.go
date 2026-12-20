package main

import (
	"context"
	"errors"
	"fmt"

	"health-service/internal/events"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var errInvalidCourierCommand = errors.New("некорректная команда сервиса курьеров")

func reserveCourierInDB(
	ctx context.Context,
	pool *pgxpool.Pool,
	command events.ReserveCourierCommand,
) (bool, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("начать транзакцию бронирования: %w", err)
	}
	defer tx.Rollback(ctx)

	attempt, err := tx.Exec(ctx, `
		INSERT INTO courier_reservations (
			order_id, reserve_command_id, slot_id, reserved
		)
		VALUES ($1, $2::text::uuid, $3, false)
		ON CONFLICT DO NOTHING
	`, command.OrderID, command.CommandID, command.SlotID)
	if err != nil {
		return false, fmt.Errorf("сохранить попытку бронирования: %w", err)
	}

	if attempt.RowsAffected() == 0 {
		var sameCommand, reserved bool
		err := tx.QueryRow(ctx, `
			SELECT reserve_command_id = $2::text::uuid AND slot_id = $3,
				reserved
			FROM courier_reservations
			WHERE order_id = $1
		`, command.OrderID, command.CommandID, command.SlotID).Scan(&sameCommand, &reserved)

		if errors.Is(err, pgx.ErrNoRows) {
			return false, fmt.Errorf(
				"%w: command_id уже использован для другого заказа",
				errInvalidCourierCommand,
			)
		}
		if err != nil {
			return false, fmt.Errorf("прочитать сохранённое бронирование: %w", err)
		}
		if !sameCommand {
			return false, fmt.Errorf(
				"%w: параметры бронирования заказа %d изменились",
				errInvalidCourierCommand, command.OrderID,
			)
		}
		return reserved, nil
	}
	// Занимаем слот, только пока он свободен
	updated, err := tx.Exec(ctx, `
		UPDATE courier_slots
		SET reserved_order_id = $2
		WHERE slot_id = $1 AND reserved_order_id IS NULL
	`, command.SlotID, command.OrderID)
	if err != nil {
		return false, fmt.Errorf("забронировать слот курьера: %w", err)
	}

	reserved := updated.RowsAffected() == 1
	if reserved {
		if _, err := tx.Exec(ctx, `
			UPDATE courier_reservations SET reserved = true WHERE order_id = $1
		`, command.OrderID); err != nil {
			return false, fmt.Errorf("сохранить результат бронирования: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("зафиксировать бронирование: %w", err)
	}
	return reserved, nil
}
