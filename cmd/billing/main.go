package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"health-service/internal/auth"
	"health-service/internal/rabbitmq"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

type OrderCreated struct {
	EventID      string    `json:"event_id"`
	EventType    string    `json:"event_type"`
	EventVersion int       `json:"event_version"`
	OccurredAt   time.Time `json:"occurred_at"`
	OrderID      int64     `json:"order_id"`
	UserID       int64     `json:"user_id"`
	Price        int64     `json:"price"`
}

type UserRegistered struct {
	UserID       int64     `json:"user_id"`
	EventType    string    `json:"event_type"`
	EventVersion int       `json:"event_version"`
	EventID      string    `json:"event_id"`
	OccurredAt   time.Time `json:"occurred_at"`
}

var eventIDPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

func openAccountInDB(ctx context.Context, pool *pgxpool.Pool, userID int64) (bool, error) {
	const query = `
		INSERT INTO accounts (user_id)
		VALUES ($1)
		ON CONFLICT (user_id) DO NOTHING
	`

	result, err := pool.Exec(ctx, query, userID)
	if err != nil {
		return false, fmt.Errorf("не удалось открыть счёт: %w", err)
	}

	return result.RowsAffected() == 1, nil
}

func getBalanceInDB(ctx context.Context, pool *pgxpool.Pool, userID int64) (int64, error) {
	const query = `
		SELECT balance
		FROM accounts
		WHERE user_id = $1
	`

	var balance int64

	// Передаём userID как параметр $1.
	// Scan записывает результат запроса в переменную balance
	err := pool.QueryRow(ctx, query, userID).Scan(&balance)
	if err != nil {
		return 0, fmt.Errorf("не удалось прочитать баланс: %w", err)
	}

	return balance, nil
}

func depositInDB(ctx context.Context, pool *pgxpool.Pool, userID, amount int64) (int64, error) {
	const query = `
		UPDATE accounts
		SET balance = balance + $2
		WHERE user_id = $1
		RETURNING balance;
	`
	if amount <= 0 {
		return 0, fmt.Errorf("сумма пополнения должна быть больше нуля")
	}

	var balance int64
	// Принимаем только положительную сумму пополнения
	// Выполняем UPDATE и читаем новый баланс через RETURNING
	err := pool.QueryRow(ctx, query, userID, amount).Scan(&balance)
	if err != nil {
		return 0, fmt.Errorf("не удалось пополнить баланс: %w", err)
	}

	return balance, nil
}

type paymentResult struct {
	EventID       string
	OccurredAt    time.Time
	Paid          bool
	SourceMatches bool // Совпадает ли ID команды с сохранённым в БД
}

type paymentResultEvent struct {
	EventID      string    `json:"event_id"`
	EventType    string    `json:"event_type"`
	EventVersion int       `json:"event_version"`
	OccurredAt   time.Time `json:"occurred_at"`
	OrderID      int64     `json:"order_id"`
	UserID       int64     `json:"user_id"`
	Amount       int64     `json:"amount"`
	Reason       string    `json:"reason,omitempty"`
}

func encodePaymentResult(order OrderCreated, result paymentResult) ([]byte, error) {
	event := paymentResultEvent{
		EventID:      result.EventID,
		EventType:    "PaymentSucceeded",
		EventVersion: 1,
		OccurredAt:   result.OccurredAt.UTC(),
		OrderID:      order.OrderID,
		UserID:       order.UserID,
		Amount:       order.Price,
	}

	if !result.Paid {
		event.EventType = "PaymentFailed"
		event.Reason = "insufficient_funds"
	}

	return json.Marshal(event)
}

func publishPaymentResult(ctx context.Context, conn *amqp.Connection, order OrderCreated, result paymentResult) error {
	body, err := encodePaymentResult(order, result)
	if err != nil {
		return fmt.Errorf("не удалось собрать JSON результата оплаты: %w", err)
	}
	return rabbitmq.PublishJSON(ctx, conn, "otus.events", "payments.results", body)
}

func payOrderInDB(
	ctx context.Context,
	pool *pgxpool.Pool,
	orderID, userID, amount int64,
	sourceID string,
) (paymentResult, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return paymentResult{}, fmt.Errorf("не удалось начать транзакцию оплаты: %w", err)
	}

	// При раннем выходе откатываем изменения. После Commit транзакция уже закрыта
	defer tx.Rollback(ctx)

	var balance int64
	// Блокируем строку счёта до конца тразнакции, чтобы параллельная оплата была в ожидании
	err = tx.QueryRow(ctx, `
		SELECT balance FROM accounts WHERE user_id = $1 FOR UPDATE
	`, userID).Scan(&balance)
	if err != nil {
		return paymentResult{}, fmt.Errorf("не удалось прочитать счёт для оплаты: %w", err)
	}

	// Денег хватает, если баланс равен цене или больше неё.
	paid := balance >= amount

	// На повторе сохраняем прежнюю запись, включая ID события результата
	insert, err := tx.Exec(ctx, `
		INSERT INTO payment_attempts (
			order_id, user_id, amount, paid, source_event_id, result_event_id, result_occurred_at
			)
			VALUES ($1, $2, $3, $4, $5::text::uuid, gen_random_uuid(), CURRENT_TIMESTAMP)
			ON CONFLICT (order_id) DO NOTHING
	`, orderID, userID, amount, paid, sourceID)
	if isUniqueViolation(err, "payment_attempts_source_event_id_key") {
		return paymentResult{}, fmt.Errorf(
			"%w: command_id оплаты уже использован для другого заказа",
			errInvalidSagaCommand,
		)
	}

	if err != nil {
		return paymentResult{}, fmt.Errorf("не удалось сохранить попытку оплаты: %w", err)
	}

	if insert.RowsAffected() == 1 && paid {
		// Только новая успешная попытка меняет баланс
		_, err = tx.Exec(ctx, `
			UPDATE accounts SET balance = balance - $2 WHERE user_id = $1
		`, userID, amount)
		if err != nil {
			return paymentResult{}, fmt.Errorf("не удалось списать деньге: %w", err)
		}
	}

	// Читаем сохранённый результат. Для повтора это результат первой обработки
	var result paymentResult
	var savedUserID, savedAmount int64
	err = tx.QueryRow(ctx, `
		SELECT user_id, amount, result_event_id::text, result_occurred_at, paid,
			source_event_id = $2::text::uuid
		FROM payment_attempts WHERE order_id = $1
	`, orderID, sourceID).Scan(
		&savedUserID, &savedAmount, &result.EventID, &result.OccurredAt,
		&result.Paid, &result.SourceMatches,
	)
	if err != nil {
		return paymentResult{}, fmt.Errorf("не удалось прочитать результат оплаты: %w", err)
	}
	if savedUserID != userID || savedAmount != amount {
		return paymentResult{}, fmt.Errorf(
			"%w: параметры оплаты заказа %d изменились",
			errInvalidSagaCommand, orderID,
		)
	}
	if err := tx.Commit(ctx); err != nil {
		return paymentResult{}, fmt.Errorf("не удалось зафиксировать оплату: %w", err)
	}
	return result, nil
}

func isUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) &&
		pgErr.Code == "23505" &&
		pgErr.ConstraintName == constraint
}

// refundPaymentInDB возвращает деньги за ранее оплаченный заказ
// Повторная доставка той же команды не изменяет баланс повторно
func refundPaymentInDB(
	ctx context.Context,
	pool *pgxpool.Pool,
	orderID int64,
	commandID string,
) error {
	// Начинаем локальную транзакцию возврата
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("не удалось начать транзакцию возврата: %w", err)
	}
	defer tx.Rollback(ctx)

	var userID int64

	// Находим владельца оплаченного заказа и блокируем его счёт
	// Соблюдаем тот же порядок блокировок, что и при списании
	err = tx.QueryRow(ctx, `
		SELECT p.user_id
		FROM payment_attempts AS p
		JOIN accounts AS a ON a.user_id = p.user_id
		WHERE p.order_id = $1
			AND p.paid = true
			AND p.source_event_id <> $2::text::uuid
		FOR UPDATE OF a
	`, orderID, commandID).Scan(&userID)

	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf(
			"%w: отсутствует подходяща оплата заказа %d",
			errInvalidSagaCommand, orderID,
		)
	}
	if err != nil {
		return fmt.Errorf("не удалось найти оплату: %w", err)
	}

	var amount int64

	// Записываем ID возврата, если деньги ещё не возвращались
	// RETURNING отдаёт фактически списанную сумму
	err = tx.QueryRow(ctx, `
		UPDATE payment_attempts
		SET refund_command_id = $2::text::uuid
		WHERE order_id = $1
			AND paid = true
			AND refund_command_id IS NULL
		RETURNING amount
	`, orderID, commandID).Scan(&amount)

	if isUniqueViolation(err, "payment_attempts_refund_command_id_key") {
		return fmt.Errorf(
			"%w: command_id возврата уже использован для другого заказа",
			errInvalidSagaCommand,
		)
	}

	// Возврат уже выполнялся. Проверяем, та ли это команда
	if errors.Is(err, pgx.ErrNoRows) {
		var sameCommand bool

		err = tx.QueryRow(ctx, `
			SELECT refund_command_id IS NOT DISTINCT FROM $2::text::uuid
			FROM payment_attempts
			WHERE order_id = $1
		`, orderID, commandID).Scan(&sameCommand)

		if err != nil {
			return fmt.Errorf("не удалось проверить возврат: %w ", err)
		}

		if !sameCommand {
			return fmt.Errorf(
				"%w: заказ %d уже возвращён другой командой",
				errInvalidSagaCommand, orderID,
			)
		}

		// Это повторная доставка уже выполненной команды
		// Баланс повторно увеличивать не требуется
		return nil
	}

	if err != nil {
		return fmt.Errorf("не удалось зарегистрировать возврат: %w", err)
	}

	// Возвращаем на счёт сумму первоначального списания
	_, err = tx.Exec(ctx, `
		UPDATE accounts
		SET balance = balance + $2
		WHERE user_id = $1
	`, userID, amount)

	if err != nil {
		return fmt.Errorf("не удалось вернуть деньги на счёт: %w", err)
	}

	// Фиксируем возврат денег и идентификатор операции вместе
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("не удалось зафиксировать возврат: %w", err)
	}
	return nil
}

type accountResponse struct {
	UserID  int64 `json:"user_id"`
	Balance int64 `json:"balance"`
}

type billingErrorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeBillingJSON(w http.ResponseWriter, status int, body any) {
	// Заголовок задаём до WriteHeader, который отправляет HTTP-статус
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(body); err != nil {
		fmt.Println("Не удалось записать JSON-ответ:", err)
	}
}

func requireBillingOwner(signingKey []byte, next func(http.ResponseWriter, *http.Request, int64)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Fields(r.Header.Get("Authorization"))
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeBillingJSON(w, http.StatusUnauthorized, billingErrorResponse{
				Code: "unauthorized", Message: "Требуется JWT",
			})
			return
		}

		userID, err := auth.ParseAccessToken(parts[1], signingKey)
		if err != nil {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeBillingJSON(w, http.StatusUnauthorized, billingErrorResponse{
				Code: "unauthorized", Message: "Недействительный JWT",
			})
			return
		}
		requestedID, err := strconv.ParseInt(r.PathValue("user_id"), 10, 64)
		if err != nil || requestedID <= 0 {
			writeBillingJSON(w, http.StatusBadRequest, billingErrorResponse{
				Code: "invalid_user_id", Message: "user_id должен быть положительным целым числом",
			})
			return
		}
		if requestedID != userID {
			writeBillingJSON(w, http.StatusForbidden, billingErrorResponse{
				Code: "forbidden", Message: "Доступ к чужому счёту запрещён",
			})
			return
		}
		// Проверки закончились, теперь обработчик может обратиться к БД
		next(w, r, userID)
	}
}

func getBalanceHandler(w http.ResponseWriter, r *http.Request, pool *pgxpool.Pool, userID int64) {
	// У запроса к БД свой срок. При отмене HTTP-запроса контекст тоже отменится
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	balance, err := getBalanceInDB(ctx, pool, userID)

	// error.is найдёт ErrNoRows даже внутри ошибки, обёрнутой через %w
	if errors.Is(err, pgx.ErrNoRows) {
		writeBillingJSON(w, http.StatusNotFound, billingErrorResponse{
			Code:    "account_not_found",
			Message: "Счёт не найден",
		})
		return
	}
	if err != nil {
		fmt.Println("Ошибка чтения баланса:", err)
		writeBillingJSON(w, http.StatusInternalServerError, billingErrorResponse{
			Code:    "internal_error",
			Message: "Не удалось прочитать баланс",
		})
		return
	}

	writeBillingJSON(w, http.StatusOK, accountResponse{
		UserID:  userID,
		Balance: balance,
	})
}

func depositHandler(w http.ResponseWriter, r *http.Request, pool *pgxpool.Pool, userID int64) {
	var input struct {
		Amount int64 `json:"amount"`
	}

	// Ограничиваем тело запроса и отклоняем поля, которых нет в контракте
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()

	// Первый Decode читает сумму, а второй проверяет, что после объекта тело закончилось
	if err := decoder.Decode(&input); err != nil || input.Amount <= 0 ||
		decoder.Decode(new(any)) != io.EOF {
		writeBillingJSON(w, http.StatusBadRequest, billingErrorResponse{
			Code:    "invalid_deposit",
			Message: "Ожидается один JSON-объект с положительной целой суммой в поле amount",
		})
		return
	}

	// Ограничиваем время операции в БД и связываем её с HTTP-запросом
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	balance, err := depositInDB(ctx, pool, userID, input.Amount)

	// errors.As извлекает ошибку PostgreSQL даже после оборачивания через %w
	var pgErr *pgconn.PgError
	switch {
	case err == nil:
		writeBillingJSON(w, http.StatusOK, accountResponse{
			UserID:  userID,
			Balance: balance,
		})
	case errors.Is(err, pgx.ErrNoRows):
		writeBillingJSON(w, http.StatusNotFound, billingErrorResponse{
			Code:    "account_not_found",
			Message: "Счёт не найден",
		})

	case errors.As(err, &pgErr) && pgErr.Code == "22003":
		// PostgreSQL отклонил UPDATE, потому что новый баланс не помещает в BIGINT
		writeBillingJSON(w, http.StatusBadRequest, billingErrorResponse{
			Code:    "balance_overflow",
			Message: "Новый баланс превышает допустимое значение",
		})
	default:
		fmt.Println("Ошибка пополнение счёта:", err)
		writeBillingJSON(w, http.StatusInternalServerError, billingErrorResponse{
			Code:    "internal_error",
			Message: "Не удалось пополнить счёт",
		})
	}
}

func handleUserRegistered(ctx context.Context, pool *pgxpool.Pool, message []byte) (bool, error) {
	var event UserRegistered
	if err := json.Unmarshal(message, &event); err != nil {
		return false, fmt.Errorf("не удалось прочитать событие: %w", err)
	}

	if event.EventType != "UserRegistered" {
		return false, fmt.Errorf("некорректный event_type")
	}

	if event.EventVersion != 1 {
		return false, fmt.Errorf("неподдерживаемая версия события: %d", event.EventVersion)
	}

	if event.UserID <= 0 {
		return false, fmt.Errorf("user_id должен быть больше нуля")
	}

	if event.EventID == "" {
		return false, fmt.Errorf("event_id обязателен")
	}

	if !eventIDPattern.MatchString(event.EventID) {
		return false, fmt.Errorf("event_id должен иметь формат UUID")
	}

	if event.OccurredAt.IsZero() {
		return false, fmt.Errorf("occured_at обязателен")
	}

	return openAccountInDB(ctx, pool, event.UserID)
}

func decodeOrderCreated(body []byte) (OrderCreated, error) {
	var event OrderCreated

	// bytes.NewReader позволяет JSON-декодеру читать байты из сообщения RabbitMQ
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&event); err != nil {
		return OrderCreated{}, fmt.Errorf("не удалось прочитать OrderCreated: %w", err)
	}

	// После первого JSON-объекта ожидаем конец сообщения
	if decoder.Decode(new(any)) != io.EOF {
		return OrderCreated{}, fmt.Errorf("ожидается один JSON-объект OrderCreated")
	}

	if event.EventType != "OrderCreated" || event.EventVersion != 1 {
		return OrderCreated{}, fmt.Errorf("неподдерживаемы тип или версия события")
	}

	if !eventIDPattern.MatchString(event.EventID) || event.OccurredAt.IsZero() {
		return OrderCreated{}, fmt.Errorf("некорректный event_id или occured_at")
	}

	if event.OrderID <= 0 || event.UserID <= 0 || event.Price <= 0 {
		return OrderCreated{}, fmt.Errorf("идентификатор заказа, пользователя или цена, не могут быть меньше либо равны 0")
	}

	return event, nil
}

func handleOrderCreated(ctx context.Context, pool *pgxpool.Pool, conn *amqp.Connection, delivery amqp.Delivery) error {
	// Body содержит байты JSON из входящего сообщения RabbitMQ
	order, err := decodeOrderCreated(delivery.Body)
	if err != nil {
		return err
	}

	// Результат возвращается после фиксации транзакции
	result, err := payOrderInDB(ctx, pool, order.OrderID, order.UserID, order.Price, order.EventID)
	if err != nil {
		return err
	}

	if err := publishPaymentResult(ctx, conn, order, result); err != nil {
		return err
	}

	// Подтверждаем только эту доставку, когда результат уже опубликован
	if err := delivery.Ack(false); err != nil {
		return fmt.Errorf("Не удалось подтвердить OrderCreated: %w", err)
	}
	return nil
}

func connectBillingDB(ctx context.Context) (*pgxpool.Pool, error) {
	dsn := os.Getenv("BILLING_DATABASE_URL")
	if dsn == "" {
		return nil, fmt.Errorf("BILLING_DATABASE_URL не задана")
	}

	contextCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("некорректная строка подключенияя биллинга")
	}

	pool, err := pgxpool.NewWithConfig(contextCtx, config)
	if err != nil {
		return nil, fmt.Errorf("не удалось создать пул биллинга: %w", err)
	}

	if err := pool.Ping(contextCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("не удалось подключиться к PostgreSQL: %w", err)
	}

	return pool, nil
}

func main() {
	signingKey := []byte(os.Getenv("JWT_SIGNING_KEY"))
	if len(signingKey) < 32 {
		fmt.Println("JWT_SIGNING_KEY должен содержать не менее 32 байт")
		return
	}

	rabbitURL := os.Getenv("RABBITMQ_URL")
	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		fmt.Printf("Не удалось подключиться к RabbitMQ: тип ошибки %T\n", err)
		return
	}
	defer conn.Close()
	fmt.Println("Подключились к RabbitMQ")

	pool, err := connectBillingDB(context.Background())
	if err != nil {
		fmt.Println(err)
		return
	}
	defer pool.Close()

	ch, err := conn.Channel()
	if err != nil {
		fmt.Println("Не удалось открыть AMQP-канал:", err)
		return
	}
	defer ch.Close()

	if err := ch.Qos(1, 0, false); err != nil {
		fmt.Println(err)
		return
	}

	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Подписывается на очередь и возвращает канал доставок
	deliveries, err := ch.ConsumeWithContext(runCtx, "billing.users.registered", "billing", false, false, false, false, nil)
	if err != nil {
		fmt.Println("Не удалось подписаться на очередь:", err)
		return
	}

	const orderQueue = "billing.orders.created"

	// Создаём долговечную очередь билинга для заказов
	if _, err := ch.QueueDeclare(orderQueue, true, false, false, false, nil); err != nil {
		fmt.Println("Не удалось объявить очередь заказов:", err)
		return
	}

	// Exchange направит в эту очередь сообщения с ключом orders.created
	if err := ch.QueueBind(orderQueue, "orders.created", "otus.events", false, nil); err != nil {
		fmt.Println("Не удалось привязать очередь заказов:", err)
		return
	}

	// autoAck=false оставляет подтверждение доставки нашему обработчику
	orderDeliveries, err := ch.ConsumeWithContext(
		runCtx, orderQueue, "billing-orders", false, false, false, false, nil,
	)
	if err != nil {
		fmt.Println("Не удалось подписаться на очередь заказов:", err)
		return
	}

	sagaDone := make(chan struct{})
	go func() {
		defer close(sagaDone)
		if err := runBillingSaga(runCtx, pool, conn); err != nil {
			fmt.Println("Обработчик саги завершился:", err)
			stop()
		}
	}()

	// Дожидаемся обработчика до закрытия пула БД и соединения с RabbitMQ
	defer func() {
		stop()
		<-sagaDone
	}()

	fmt.Println("Биллинг ждёт событий")

	// Правила маршрутизации для локального HTTP API биллинга
	mux := http.NewServeMux()
	mux.HandleFunc("GET /accounts/{user_id}", requireBillingOwner(signingKey, func(w http.ResponseWriter, r *http.Request, userID int64) {
		// Передаём пул БД и ID, который уже проверила обёртка
		getBalanceHandler(w, r, pool, userID)
	},
	))

	// Правила маршрутизации для локального HTTP API биллинга, метод POST
	mux.HandleFunc("POST /accounts/{user_id}/deposits", requireBillingOwner(signingKey, func(w http.ResponseWriter, r *http.Request, userID int64) {
		// Передаём пул БД и ID, который уже проверила обёртка
		depositHandler(w, r, pool, userID)
	},
	))

	addr := os.Getenv("BILLING_HTTP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8001"
	}

	// Локальный сервис пользователей уже слушает 8000, биллинг возьмёт 8001
	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	// Сначала остановим HTTP, затем отложенные вызовы закроют канал и пул БД
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			fmt.Println("Не удалось штатно остановить HTTP:", err)
			_ = server.Close()
		}
	}()

	// Пока HTTP принимает запросы, main() читает доставки RabbitMQ
	go func() {
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			fmt.Println("HTTP-сервер биллинга завершился с ошибкой:", err)
			// Отменяем подписку, чтобы цикл RabbitMQ тоже завершился
			stop()
		}
	}()
	defer fmt.Println("Цикл подписок завершён")

	for {
		select {
		case <-runCtx.Done():
			//Завершаем цикл по сигналу остановки
			return

		case delivery, ok := <-deliveries:
			if !ok {
				return
			}

			queryCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			created, err := handleUserRegistered(queryCtx, pool, delivery.Body)
			cancel()

			if err != nil {
				fmt.Println("Не удалось обработоать UserRegistered:", err)
				return
			}
			// Подтверждаем только эту доставку после успешной обработки регистрации.
			if err := delivery.Ack(false); err != nil {
				fmt.Println("Не удалось подтвердить UserRegistered:", err)
				return
			}

			fmt.Println("Событие обработано. Новый счёт:", created)

		case delivery, ok := <-orderDeliveries:
			if !ok {
				return
			}

			orderCtx, cancel := context.WithTimeout(runCtx, 5*time.Second)
			err := handleOrderCreated(orderCtx, pool, conn, delivery)
			cancel()

			if err != nil {
				fmt.Println("Не удалось обработать OrderCreated:", err)
				return
			}
			fmt.Println("OrderCreated обработан")
		}
	}
}
