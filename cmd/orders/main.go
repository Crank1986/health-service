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

func createOrderInDB(ctx context.Context, pool *pgxpool.Pool, userID, price int64) (order, error) {
	const query = `
		INSERT INTO orders (user_id, price)
		VALUES ($1, $2)
		RETURNING id, user_id, price, status, created_event_id::text, created_at
	`

	var created order
	row := pool.QueryRow(ctx, query, userID, price)

	// Scan записывает колонки RETURNING в поля структуры в том же порядке
	err := row.Scan(
		&created.ID,
		&created.UserID,
		&created.Price,
		&created.Status,
		&created.CreatedEventID,
		&created.CreatedAt,
	)

	if err != nil {
		return order{}, fmt.Errorf("не удалось создать заказ: %w", err)
	}

	return created, nil
}

func getOrderInDB(ctx context.Context, pool *pgxpool.Pool, orderID int64) (order, error) {
	const query = `
		SELECT id, user_id, price, status, COALESCE(reason, '')
		FROM orders
		WHERE id = $1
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

func decodeOrderPrice(body io.Reader) (int64, error) {
	var input struct {
		Price int64 `json:"price"`
	}

	// Читаем JSON и отклоняем поля, которых нет в контракте
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&input); err != nil {
		return 0, fmt.Errorf("не удалось прочитать цену заказа: %w", err)
	}

	// После первого JSON-объекта ожидаем конец тела запроса
	if decoder.Decode(new(any)) != io.EOF {
		return 0, fmt.Errorf("Ожидается один JSON-объект")
	}

	if input.Price <= 0 {
		return 0, fmt.Errorf("цена заказа должна быть больше ноля")
	}

	return input.Price, nil
}

func createOrderHandler(
	w http.ResponseWriter,
	r *http.Request,
	pool *pgxpool.Pool,
	userID int64,
	publish func(context.Context, order) error,
) {
	//ограничиваем тело запроса и читаем цену
	price, err := decodeOrderPrice(http.MaxBytesReader(w, r.Body, 4096))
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

	created, err := createOrderInDB(ctx, pool, userID, price)
	if err != nil {
		fmt.Println("ошибка записи заказа:", err)
		writeOrderJSON(w, http.StatusInternalServerError, orderError{
			Code:    "internal_error",
			Message: "Не удалось создать заказ",
		})
		return
	}

	// Отвечаем 201 только после подтверждения публикации
	if err := publish(ctx, created); err != nil {
		fmt.Printf("Заказ %d сохранён, публикация не подтверждена: %v\n", created.ID, err)
		writeOrderJSON(w, http.StatusServiceUnavailable, orderError{
			Code:    "publish_failed",
			Message: "Не удалось подтвердить публикацию заказа",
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

	// Функция запоминает conn, чтобы обработчику хватило контекста и заказа
	publish := func(ctx context.Context, created order) error {
		return publishOrderCreated(ctx, conn, created)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", requireOrderUser(signingKey, func(w http.ResponseWriter, r *http.Request, userID int64) {
		createOrderHandler(w, r, pool, userID, publish)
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
