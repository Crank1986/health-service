package main

import (
	"context"
	"errors"
	"fmt"

	"health-service/internal/events"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var errInvalidWarehouseCommand = errors.New("некорректная команда склада")

// reserveStockInDB сохраняет результат резерва по заказу
// false без ошибки означает, что товар отсутствует или остатка не хватает

func reserveStockInDB(
	ctx context.Context,
	pool *pgxpool.Pool,
	command events.ReserveStockCommand,
) (bool, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("начать транзакцию резерва: %w", err)
	}
	defer tx.Rollback(ctx)

	attempt, err := tx.Exec(ctx, `
		INSERT INTO stock_reservations (
			order_id, reserve_command_id, product_id, quantity, reserved
		)
		VALUES ($1, $2::text::uuid, $3, $4, false)
		ON CONFLICT DO NOTHING
	`, command.OrderID, command.CommandID, command.ProductID, command.Quantity)
	if err != nil {
		return false, fmt.Errorf("сохранить попытку резерва: %w", err)
	}

	if attempt.RowsAffected() == 0 {
		// При повторе читаем сохранённый исход и сверяем параметры
		var sameCommand, reserved bool
		err := tx.QueryRow(ctx, `
			SELECT reserve_command_id = $2::text::uuid
				AND product_id = $3 AND quantity = $4,
				reserved
			FROM stock_reservations
			WHERE order_id = $1
		`, command.OrderID, command.CommandID, command.ProductID, command.Quantity).
			Scan(&sameCommand, &reserved)

		if errors.Is(err, pgx.ErrNoRows) {
			return false, fmt.Errorf(
				"%w: command_id резерва уже использван для другого заказа",
				errInvalidWarehouseCommand,
			)
		}
		if err != nil {
			return false, fmt.Errorf("прочитать сохранённый резерв: %w", err)
		}
		if !sameCommand {
			return false, fmt.Errorf(
				"%w: параметры резерва заказа %d измененились",
				errInvalidWarehouseCommand, command.OrderID,
			)
		}
		return reserved, nil
	}

	//Проверка остатка и его уменьшеине происходят в одном UPDATE
	updated, err := tx.Exec(ctx, `
		UPDATE warehouse_stock
		SET available = available - $2
		WHERE product_id = $1 AND available >= $2
	`, command.ProductID, command.Quantity)
	if err != nil {
		return false, fmt.Errorf("уменьшить остаток товара: %w", err)
	}

	reserved := updated.RowsAffected() == 1
	if reserved {
		if _, err := tx.Exec(ctx, `
			UPDATE stock_reservations SET reserved = true WHERE order_id = $1
		`, command.OrderID); err != nil {
			return false, fmt.Errorf("зафиксировать результат резерва: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("зафиксировать транзакцию резерва: %w", err)
	}
	return reserved, nil
}

// releaseStockInDB возвращает ранее зарезервированное количество на склад
func releaseStockInDB(
	ctx context.Context,
	pool *pgxpool.Pool,
	command events.SagaHeader,
) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("начать транзакцию снятия резерва: %w", err)
	}
	defer tx.Rollback(ctx)

	// Снимаем успешный резерв один раз и получаем его исходные параметры
	var productID, quantity int64
	err = tx.QueryRow(ctx, `
		UPDATE stock_reservations
		SET release_command_id = $2::text::uuid
		WHERE order_id = $1
			AND reserved
			AND release_command_id IS NULL
			AND reserve_command_id <> $2::text::uuid
		RETURNING product_id, quantity
	`, command.OrderID, command.CommandID).Scan(&productID, &quantity)

	if errors.Is(err, pgx.ErrNoRows) {
		var sameRelease bool
		err := tx.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM stock_reservations
				WHERE order_id = $1 AND release_command_id = $2::text::uuid
			)
		`, command.OrderID, command.CommandID).Scan(&sameRelease)
		if err != nil {
			return fmt.Errorf("проверить снатие резерва: %w", err)
		}
		if sameRelease {
			return nil
		}
		return fmt.Errorf(
			"%w: нет подходящего резерва для снаяти по заказу %d",
			errInvalidWarehouseCommand, command.OrderID,
		)
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" &&
		pgErr.ConstraintName == "stock_reservations_release_command_id_key" {
		return fmt.Errorf(
			"%w: command_id снятия резерва уже использован для другого заказа",
			errInvalidWarehouseCommand,
		)
	}
	if err != nil {
		return fmt.Errorf("сохранить снатие резерва: %w", err)
	}

	updated, err := tx.Exec(ctx, `
		UPDATE warehouse_stock SET available = available + $2 WHERE product_id = $1
	`, productID, quantity)
	if err != nil {
		return fmt.Errorf("восстановить остаток товара: %w", err)
	}
	if updated.RowsAffected() != 1 {
		return fmt.Errorf("отсутствует строка остатка товара %d", productID)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("зафиксировать снатие резерва: %w", err)
	}
	return nil
}
