package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"health-service/internal/auth"
	"health-service/internal/events"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

type order struct {
	ID     int64  `json:"id"`
	UserID int64  `json:"user_id"`
	Price  int64  `json:"price"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`

	// Эти поля понадобятся для OrderCreated. Тег json:"-" скрывает их в HTTP-ответе
	CreatedEventID string    `json:"-"`
	CreatedAt      time.Time `json:"-"`
}

type orderError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

var errIdempotencyKeyConflict = errors.New("ключ идемпотентности уже использован с другими параметрами")

func writeOrderJSON(w http.ResponseWriter, status int, body any) {
	// Заголовок задаём до отправки HTTP-статуса
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		fmt.Println("Не удалось записать JSON-ответ:", err)
	}
}

func requireOrderUser(signingKey []byte, next func(http.ResponseWriter, *http.Request, int64)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// В заголовке ожидаем две части: Bearer и сам JWT
		parts := strings.Fields(r.Header.Get("Authorization"))
		if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
			userID, err := auth.ParseAccessToken(parts[1], signingKey)
			if err == nil {
				// передаём обработчику ID владельца из проверенного JWT
				next(w, r, userID)
				return
			}
		}
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeOrderJSON(w, http.StatusUnauthorized, orderError{
			Code:    "unauthorized",
			Message: "Требуется действительный JWT",
		})
	}
}

func createOrderInDB(
	ctx context.Context,
	pool *pgxpool.Pool,
	userID int64,
	input createOrderInput,
	idempotencyKey string,
) (order, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return order{}, fmt.Errorf("начать создание заказа: %w", err)
	}
	defer tx.Rollback(ctx)

	var created order
	err = tx.QueryRow(ctx, `
		INSERT INTO orders (user_id, price, idempotency_key)
		VALUES ($1, $2, NULLIF($3, ''))
		ON CONFLICT ON CONSTRAINT idempotency_key_user_id_key DO NOTHING
		RETURNING id, user_id, price, status
	`, userID, input.Price, idempotencyKey).Scan(
		&created.ID, &created.UserID, &created.Price, &created.Status,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		var existingID int64
		var savedInput createOrderInput

		err = tx.QueryRow(ctx, `
			SELECT o.id, o.price, s.product_id, s.quantity, s.slot_id
			FROM orders AS o
			JOIN order_sagas AS s ON o.id = s.order_id
			WHERE o.user_id = $1
			AND o.idempotency_key = $2
		`, userID, idempotencyKey).Scan(
			&existingID, &savedInput.Price, &savedInput.ProductID,
			&savedInput.Quantity, &savedInput.SlotID,
		)
		if err != nil {
			return order{}, fmt.Errorf("прочитать заказ по ключу идемпотентности: %w", err)
		}

		if savedInput != input {
			return order{}, errIdempotencyKeyConflict
		}

		return order{
			ID:     existingID,
			UserID: userID,
			Price:  savedInput.Price,
			Status: "pending",
		}, nil
	}

	if err != nil {
		return order{}, fmt.Errorf("создать заказ: %w", err)
	}

	data := sagaOrderData{
		orderID:   created.ID,
		userID:    created.UserID,
		price:     created.Price,
		productID: input.ProductID,
		quantity:  input.Quantity,
		slotID:    input.SlotID,
	}
	commandID, err := enqueueSagaCommand(ctx, tx, data, sagaAwaitingPayment)
	if err != nil {
		return order{}, err
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO order_sagas (
			order_id, product_id, quantity, slot_id, phase, expected_command_id
		)
		VALUES($1, $2, $3, $4, $5, $6::text::uuid)
	`, created.ID, input.ProductID, input.Quantity, input.SlotID,
		string(sagaAwaitingPayment), commandID)
	if err != nil {
		return order{}, fmt.Errorf("сохранить начальное состояние саги: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return order{}, fmt.Errorf("зафиксировать создание заказа: %w", err)
	}
	return created, nil
}

func getOrderInDB(ctx context.Context, pool *pgxpool.Pool, orderID int64) (order, error) {
	const query = `
		SELECT o.id, o.user_id, o.price,
			CASE
				WHEN s.order_id IS NULL THEN o.status
				WHEN s.phase = 'completed' THEN 'completed'
				WHEN s.phase = 'rejected' THEN 'rejected'
				ELSE 'pending'
			END,
			COALESCE(
				CASE
					WHEN s.order_id IS NULL THEN o.reason
					WHEN s.phase = 'rejected' THEN s.decline_reason
				END, ''
			)
		FROM orders AS o
		LEFT JOIN order_sagas AS s ON s.order_id = o.id
		WHERE o.id = $1
	`

	var found order
	err := pool.QueryRow(ctx, query, orderID).Scan(
		&found.ID, &found.UserID, &found.Price, &found.Status, &found.Reason,
	)
	if err != nil {
		return order{}, fmt.Errorf("не удалось прочитать заказ: %w", err)
	}

	return found, nil
}

func getOrderHandler(w http.ResponseWriter, r *http.Request, pool *pgxpool.Pool, userID int64) {
	// Берём ID заказа из пути, а userID уже проверн JWT-обёрткой
	orderID, err := strconv.ParseInt(r.PathValue("order_id"), 10, 64)
	if err != nil || orderID <= 0 {
		writeOrderJSON(w, http.StatusBadRequest, orderError{
			Code:    "invalid_order_id",
			Message: "ID заказа должен быить положительным целым числом",
		})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	found, err := getOrderInDB(ctx, pool, orderID)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		writeOrderJSON(w, http.StatusNotFound, orderError{
			Code:    "order_not_found",
			Message: "Заказ не найден",
		})
	case err != nil:
		fmt.Println("Ошибка чтения заказа:", err)
		writeOrderJSON(w, http.StatusInternalServerError, orderError{
			Code:    "internal_error",
			Message: "Не удалось прочитать заказ",
		})
	case found.UserID != userID:
		writeOrderJSON(w, http.StatusForbidden, orderError{
			Code:    "forbbiden",
			Message: "Доступ к чужому заказу запрещён",
		})
	default:
		writeOrderJSON(w, http.StatusOK, found)
	}
}

func applyPaymentResult(ctx context.Context, pool *pgxpool.Pool, payment events.PaymentResult) error {
	status := "paid"
	if payment.EventType == "PaymentFailed" {
		status = "rejected"
	}

	// Оба запроса используют одинаковый порядок параметров
	args := []any{
		payment.OrderID, payment.UserID, payment.Amount, status, payment.Reason, payment.EventID,
	}

	// Статус и айди события сохраняются одной операцией
	updated, err := pool.Exec(ctx, `
		UPDATE orders
		SET status = $4,
			reason = NULLIF($5::text, ''),
			payment_event_id = $6::text::uuid
		WHERE id = $1 AND user_id = $2 AND price = $3
			AND status = 'pending'
	`, args...)
	if err != nil {
		return fmt.Errorf("не удалось обновить заказ %d: %w", payment.OrderID, err)
	}
	if updated.RowsAffected() == 1 {
		return nil
	}

	// Если строку не обновилася, выясняем, был ли уже применён тот же результат
	var alreadyApplied bool
	err = pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM orders
			WHERE id = $1 AND user_id = $2 AND price = $3
				AND status = $4
				AND reason IS NOT DISTINCT FROM NULLIF($5::text, '')
				AND payment_event_id = $6::text::uuid
		)
	`, args...).Scan(&alreadyApplied)
	if err != nil {
		return fmt.Errorf("не удалось проверить результат заказа %d: %w", payment.OrderID, err)
	}
	if alreadyApplied {
		return nil
	}
	return fmt.Errorf("результат оплаты не совпадает с заказом %d или его итогом", payment.OrderID)
}

type createOrderInput struct {
	Price     int64 `json:"price"`
	ProductID int64 `json:"product_id"`
	Quantity  int64 `json:"quantity"`
	SlotID    int64 `json:"slot_id"`
}

func decodeCreateOrder(body io.Reader) (createOrderInput, error) {
	var input createOrderInput
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&input); err != nil {
		return createOrderInput{}, fmt.Errorf("прочитать параметры заказа: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return createOrderInput{}, fmt.Errorf("ожидается один JSON-объект")
	}
	if input.Price <= 0 || input.ProductID <= 0 || input.Quantity <= 0 || input.SlotID <= 0 {
		return createOrderInput{}, fmt.Errorf(
			"price, product_id, quantity и slot_id должны быть положительными",
		)
	}
	return input, nil
}

func createOrderHandler(
	w http.ResponseWriter,
	r *http.Request,
	pool *pgxpool.Pool,
	userID int64,
) {
	//ограничиваем тело запроса и читаем цену
	input, err := decodeCreateOrder(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		writeOrderJSON(w, http.StatusBadRequest, orderError{
			Code:    "invalid_order",
			Message: err.Error(),
		})
		return
	}

	// Запись и публикация используют общий лимит времени
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	idempotencyKey := r.Header.Get("Idempotency-Key")

	created, err := createOrderInDB(ctx, pool, userID, input, idempotencyKey)

	if errors.Is(err, errIdempotencyKeyConflict) {
		writeOrderJSON(w, http.StatusConflict, orderError{
			Code:    "idempotency_key_conflict",
			Message: errIdempotencyKeyConflict.Error(),
		})
		return
	}

	if err != nil {
		fmt.Println("ошибка записи заказа:", err)
		writeOrderJSON(w, http.StatusInternalServerError, orderError{
			Code:    "internal_error",
			Message: "Не удалось создать заказ",
		})
		return
	}

	writeOrderJSON(w, http.StatusCreated, created)
}

type orderCreatedEvent struct {
	EventID      string    `json:"event_id"`
	EventType    string    `json:"event_type"`
	EventVersion int       `json:"event_version"`
	OccurredAt   time.Time `json:"occurred_at"`
	OrderID      int64     `json:"order_id"`
	UserID       int64     `json:"user_id"`
	Price        int64     `json:"price"`
}

func publishOrderCreated(ctx context.Context, conn *amqp.Connection, created order) error {
	// Собираем событие из заказа который уже сохранили в постгресе
	event := orderCreatedEvent{
		EventID:      created.CreatedEventID,
		EventType:    "OrderCreated",
		EventVersion: 1,
		OccurredAt:   created.CreatedAt.UTC(),
		OrderID:      created.ID,
		UserID:       created.UserID,
		Price:        created.Price,
	}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("не удалось собрать OrderCreated: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("не удалось открыть канал публикации: %w", err)
	}
	defer ch.Close()

	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("не удалось включить подтверждения публикации: %w", err)
	}

	// mandatory=true просит брокер вернуть сообщение, если для него нет очереди
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	confirmation, err := ch.PublishWithDeferredConfirmWithContext(
		ctx, "otus.events", "orders.created", true, false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
	if err != nil {
		return fmt.Errorf("не удалось опубликовать OrderCreated: %w", err)
	}

	confirmed, err := confirmation.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("не удалось дождаться подтверждения OrderCreated: %w", err)
	}
	if !confirmed {
		return fmt.Errorf("RabbitMQ не подтвердил публикацию OrderCreated")
	}

	select {
	case returned, ok := <-returns:
		if !ok {
			return fmt.Errorf("канал возвратов RabbitMQ закрылся")
		}
		return fmt.Errorf("OrderCreated не попал в очередь: %s", returned.ReplyText)
	default:
		return nil
	}
}

func subscribePaymentResults(ctx context.Context, ch *amqp.Channel) (<-chan amqp.Delivery, error) {
	const queueName = "orders.payments.results"

	// Создаём долговечную очередь и связываем её с ключом оплаты
	if _, err := ch.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		return nil, fmt.Errorf("не удалось объявить очередь результатов оплаты: %w", err)
	}
	if err := ch.QueueBind(queueName, "payments.results", "otus.events", false, nil); err != nil {
		return nil, fmt.Errorf("не удалось привязать очередь результатов оплаты: %w", err)
	}
	if err := ch.Qos(1, 0, false); err != nil {
		return nil, fmt.Errorf("не удалось настроить prefetch: %w", err)
	}

	// autoAck=false оставляет подтверждение доставки нашему обработчику
	return ch.ConsumeWithContext(ctx, queueName, "orders-payments", false, false, false, false, nil)
}

func handlePaymentDelivery(ctx context.Context, pool *pgxpool.Pool, delivery amqp.Delivery) error {
	payment, err := events.DecodePaymentResult(delivery.Body)
	if err != nil {
		// Повтор доставки не исправит некорректный JSON или тип события
		fmt.Println("Отклоняем некорректный результат оплаты:", err)
		return delivery.Reject(false)
	}

	if err := applyPaymentResult(ctx, pool, payment); err != nil {
		return err
	}

	return delivery.Ack(false)
}

func main() {
	signingKey := []byte(os.Getenv("JWT_SIGNING_KEY"))
	if len(signingKey) < 32 {
		fmt.Println("JWT_SIGNING_KEY должен содержать не менее 32 байт")
		return
	}

	databaseURL := os.Getenv("ORDERS_DATABASE_URL")
	rabbitURL := os.Getenv("RABBITMQ_URL")
	if databaseURL == "" || rabbitURL == "" {
		fmt.Println("Задай ORDERS_DATABASE_URL и RABBITMQ_URL")
		return
	}

	// Проверяем подключение к постргресу до запуска HTTP
	dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(dbCtx, databaseURL)
	if err != nil {
		fmt.Printf("Не удалось настроить подключение к БД заказов: %T\n", err)
		return
	}
	defer pool.Close()

	if err := pool.Ping(dbCtx); err != nil {
		fmt.Println("Не удалось подключиться к БД заказов:", err)
		return
	}

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		fmt.Printf("Не удалось подключиться к RabbitMQ: %T\n", err)
		return
	}
	defer conn.Close()

	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ch, err := conn.Channel()
	if err != nil {
		fmt.Println("Не удалось открыть канал для чтения результатов:", err)
		return
	}
	defer ch.Close()

	deliveries, err := subscribePaymentResults(runCtx, ch)
	if err != nil {
		fmt.Println("Не удалось подписаться на результаты оплаты:", err)
		return
	}

	var sagaWorkers sync.WaitGroup
	sagaWorkers.Add(2)

	go func() {
		defer sagaWorkers.Done()
		runSagaOutbox(runCtx, pool, conn)
	}()

	go func() {
		defer sagaWorkers.Done()
		if err := runSagaResults(runCtx, pool, conn); err != nil {
			fmt.Println("обработчик результатов саги завершился:", err)
			stop()
		}
	}()

	defer func() {
		stop()
		sagaWorkers.Wait()
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", requireOrderUser(signingKey, func(w http.ResponseWriter, r *http.Request, userID int64) {
		createOrderHandler(w, r, pool, userID)
	},
	))
	mux.HandleFunc("GET /orders/{order_id}", requireOrderUser(signingKey, func(w http.ResponseWriter, r *http.Request, userID int64) {
		getOrderHandler(w, r, pool, userID)
	}))

	addr := os.Getenv("ORDERS_HTTP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8002"
	}

	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	// при завершении main даём HTTP-серверу время закончить запросы
	defer func() {
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelShutdown()
		if err := server.Shutdown(shutdownCtx); err != nil {
			fmt.Println("Не удалось штатно остановить HTTP-сервер заказов:", err)
			_ = server.Close()
		}
	}()

	// HTTP работает в отдельной горутине, пока main читает очередь
	go func() {
		fmt.Println("Сервис заказов слдушает", server.Addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Println("HTTP-сервер заказов завершился:", err)
			stop()
		}
	}()

	for delivery := range deliveries {
		deliveryCtx, cancelDelivery := context.WithTimeout(runCtx, 5*time.Second)
		err := handlePaymentDelivery(deliveryCtx, pool, delivery)
		cancelDelivery()

		if err != nil {
			fmt.Println("Не удалось обработать результат оплаты:", err)
			return
		}
	}
}
