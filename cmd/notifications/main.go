package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"health-service/internal/auth"
	"health-service/internal/events"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

const paymentQueue = "notification.payments.results"

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type notification struct {
	ID      int64  `json:"id"`
	UserID  int64  `json:"user_id"`
	OrderID int64  `json:"order_id"`
	Email   string `json:"email"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}

type service struct {
	pool         *pgxpool.Pool
	signingKey   []byte
	httpClient   *http.Client
	usersBaseURL string
	serviceToken string
}

type notificationList struct {
	Items []notification `json:"items"`
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	// Сначала выставляем заголовок, затем отправляем статус и тело
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(body); err != nil {
		fmt.Println("Не удалось записать JSON-ответ", err)
	}
}

func writeUnauthoruzed(w http.ResponseWriter) {
	// Сообщаем клиенту, что для доступа используется Bearer-токен
	w.Header().Set("WWW-Authenticate", "Bearer")
	writeJSON(w, http.StatusUnauthorized, apiError{
		Code:    "unauthorized",
		Message: "Требуется действительный JWT",
	})
}

func (s *service) listByUser(ctx context.Context, userID int64) ([]notification, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, user_id, order_id, email, subject, body
		FROM notifications
		WHERE user_id = $1
		ORDER BY id
	`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	// Пустой срез превратится в [] при записи JSON
	items := make([]notification, 0)
	for rows.Next() {
		var item notification
		if err := rows.Scan(
			&item.ID, &item.UserID, &item.OrderID,
			&item.Email, &item.Subject, &item.Body,
		); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (s *service) handleList(w http.ResponseWriter, r *http.Request) {
	// из заголовка получаем две части: Bearer и токен
	parts := strings.Fields(r.Header.Get("Authorization"))
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		writeUnauthoruzed(w)
		return
	}

	// ID владельца получаем после проверки JWT
	userID, err := auth.ParseAccessToken(parts[1], s.signingKey)
	if err != nil {
		writeUnauthoruzed(w)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	items, err := s.listByUser(ctx, userID)
	if err != nil {
		fmt.Println("Не удалось провитчать уведомления:", err)
		writeJSON(w, http.StatusInternalServerError, apiError{
			Code:    "internal_error",
			Message: "Не удалось получить уведомления",
		})
		return
	}

	writeJSON(w, http.StatusOK, notificationList{Items: items})
}

func (s *service) getUserEmail(ctx context.Context, userID int64) (string, error) {
	contactURL := fmt.Sprintf("%s/internal/users/%d/contact", s.usersBaseURL, userID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, contactURL, nil)
	if err != nil {
		return "", fmt.Errorf("не удалось собрать запрос контакта: %w", err)
	}

	// Для вызова между сервисам используем отдельный токен
	req.Header.Set("Authorization", "Bearer "+s.serviceToken)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("не удалось запросить контакт пользователя: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("сервис пользователей вернул HTTP %d для пользователя %d", resp.StatusCode, userID)
	}

	var contact struct {
		UserID int64  `json:"user_id"`
		Email  string `json:"email"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&contact); err != nil {
		return "", fmt.Errorf("не удалось прочитать контакт пользователя: %w", err)
	}

	email := strings.TrimSpace(contact.Email)
	if contact.UserID != userID || email == "" {
		return "", fmt.Errorf("некорректный контакт пользователя %d", userID)
	}

	return email, nil
}

var errNotificationConflict = errors.New("результат оплаты конфликтует с сохранённым уведомлением")

func (s *service) notificationExists(ctx context.Context, payment events.PaymentResult) (bool, error) {
	// Ищем по UUID события или по паре "заказ + тип результата"
	var total, matching int64
	err := s.pool.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (
			WHERE order_id = $2 AND payment_event_type = $3 AND user_id = $4
		)
		FROM notifications
		WHERE payment_event_id = $1::text::uuid
			OR (order_id = $2 AND payment_event_type = $3)
	`, payment.EventID, payment.OrderID, payment.EventType, payment.UserID).Scan(&total, &matching)
	if err != nil {
		return false, fmt.Errorf("не удалось проверить повтор уведомления: %w", err)
	}

	if total != matching {
		return false, errNotificationConflict
	}

	return matching > 0, nil
}

func (s *service) saveNotification(ctx context.Context, payment events.PaymentResult) error {
	// Если письмо уже сохранено, оставляем его с исходным email
	exists, err := s.notificationExists(ctx, payment)
	if err != nil || exists {
		return err
	}

	email, err := s.getUserEmail(ctx, payment.UserID)
	if err != nil {
		return err
	}

	subject := "Заказ оплачен"
	body := fmt.Sprintf("Заказ №%d оплачен. Списано %d коп.", payment.OrderID, payment.Amount)

	if payment.EventType == "PaymentFailed" {
		subject = "Заказ не оплачен"
		body = fmt.Sprintf(
			"Заказ №%d не оплачен. Недостаточно средств. Цена заказ - %d коп.", payment.OrderID, payment.Amount,
		)
	}

	// Ограничение UNIQUE защитят от дубля при одновременной обработке
	inserted, err := s.pool.Exec(ctx, `
		INSERT INTO notifications (
			user_id, order_Id, email, subject, body, payment_event_id, payment_event_type
		)
		VALUES($1,$2,$3,$4,$5,$6::text::uuid, $7)
		ON CONFLICT DO NOTHING
	`, payment.UserID, payment.OrderID, email, subject, body, payment.EventID, payment.EventType)
	if err != nil {
		return fmt.Errorf("не удалось сохранить уведомление: %w", err)
	}
	if inserted.RowsAffected() == 1 {
		return nil
	}

	// Другая реплика могла сохранить письмо между проверкой и INSERT
	exists, err = s.notificationExists(ctx, payment)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("не удалось подтвердить сохранение уведомления для заказа %d", payment.OrderID)
	}
	return nil
}

func (s *service) handleDelivery(ctx context.Context, delivery amqp.Delivery) error {
	payment, err := events.DecodePaymentResult(delivery.Body)
	if err != nil {
		fmt.Println("Отклоняем некорректный результат оплаты:", err)
		return delivery.Reject(false)
	}
	if err := s.saveNotification(ctx, payment); err != nil {
		if errors.Is(err, errNotificationConflict) {
			fmt.Printf("Отлоняем конфликтующее событие %s для закза %d\n", payment.EventID, payment.OrderID)
			return delivery.Reject(false)
		}
		return err
	}

	// письмо сохранено или уже существовало как допустимый повтор
	return delivery.Ack(false)
}

func subscribe(ctx context.Context, ch *amqp.Channel) (<-chan amqp.Delivery, error) {
	// Создаём отдельную очередь сервис уведомлений
	if _, err := ch.QueueDeclare(paymentQueue, true, false, false, false, nil); err != nil {
		return nil, fmt.Errorf("не удалось объявить очередь уведомлений: %w", err)
	}

	// Биллинг публикует в otus.events с ключом payments.results
	if err := ch.QueueBind(paymentQueue, "payments.results", "otus.events", false, nil); err != nil {
		return nil, fmt.Errorf("не удалось привязать очередь уведомлений: %w", err)
	}

	if err := ch.Qos(1, 0, false); err != nil {
		return nil, fmt.Errorf("не удалось настроить prefetch: %w", err)
	}

	// autoAck=false оставляет подвтерждение обработчику
	return ch.ConsumeWithContext(ctx, paymentQueue, "notifications-payments", false, false, false, false, nil)
}

func run() error {
	dbURL := os.Getenv("NOTIFICATIONS_DATABASE_URL")
	rabbitURL := os.Getenv("RABBITMQ_URL")
	serviceToken := os.Getenv("NOTIFICATIONS_SERVICE_TOKEN")
	signingKey := []byte(os.Getenv("JWT_SIGNING_KEY"))

	if dbURL == "" || rabbitURL == "" || strings.TrimSpace(serviceToken) == "" {
		return fmt.Errorf("Задай NOTIFICATIONS_DATABASE_URL, RABBITMQ_URL и NOTIFICATIONS_SERVICE_TOKEN")
	}
	if len(signingKey) < 32 {
		return fmt.Errorf("JWT_SIGNING_KEY должен содержать не менее 32 байт")
	}

	// Адреса по умолчанию подходят для локального запуска
	usersBaseURL := strings.TrimRight(os.Getenv("USERS_BASE_URL"), "/")
	if usersBaseURL == "" {
		usersBaseURL = "http://127.0.0.1:8000"
	}
	addr := os.Getenv("NOTIFICATIONS_HTTP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8003"
	}

	// Ctrl+C или SIGTERM отменяет контекст работы сервиса
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbCtx, cancelDB := context.WithTimeout(runCtx, 5*time.Second)
	defer cancelDB()

	pool, err := pgxpool.New(dbCtx, dbURL)
	if err != nil {
		return fmt.Errorf("не удалось настроить подключение к БД уведомлений: %T", err)
	}
	defer pool.Close()

	if err := pool.Ping(dbCtx); err != nil {
		return fmt.Errorf("не удалось подключиться к БД уведомлений: %w", err)
	}
	cancelDB()

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		return fmt.Errorf("не удалось подключитсья к RabbitMQ: %T", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("не удалось открыть канал уведомлений: %w", err)
	}
	defer ch.Close()

	deliveries, err := subscribe(runCtx, ch)
	if err != nil {
		return fmt.Errorf("не удалось подписаться на резульататы оплаты: %w", err)
	}

	s := &service{
		pool:         pool,
		httpClient:   &http.Client{Timeout: 5 * time.Second},
		usersBaseURL: usersBaseURL,
		serviceToken: serviceToken,
		signingKey:   signingKey,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /notifications", s.handleList)

	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	defer func() {
		// для остановки HTTP используем новый контекст даже если runCtx уже отменён
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			fmt.Println("Не удалось штатно отсановить HTTP-сервер уведомлений:", err)
			_ = server.Close()
		}
	}()

	// HTTP работает в горутине а run ждёт события и сигналы
	serverErrors := make(chan error, 1)
	go func() {
		fmt.Println("Сервис уведомлений слушает", addr)
		serverErrors <- server.ListenAndServe()
	}()

	for {
		select {
		case <-runCtx.Done():
			return nil

		case err := <-serverErrors:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return fmt.Errorf("HTTP-сервер уведомлений завершился: %w", err)

		case delivery, ok := <-deliveries:
			if !ok {
				if runCtx.Err() != nil {
					return nil
				}
				return fmt.Errorf("подписка на результаты оплаты закрылась")
			}

			deliveryCtx, cancel := context.WithTimeout(runCtx, 10*time.Second)
			err := s.handleDelivery(deliveryCtx, delivery)
			cancel()

			if err != nil {
				if runCtx.Err() != nil {
					return nil
				}
				return fmt.Errorf("не удалось обработать доставку результата оплаты: %w", err)
			}
		}
	}
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
