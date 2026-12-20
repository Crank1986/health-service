package events

// SagaVersion определяет версию JSON-контракта команд и результатов
const SagaVersion = 1

// SagaMessageType определяет действие участника или результат этого действия
type SagaMessageType string

// Команды которые сервис заказов отправляет участникам саги
const (
	ChargePayment  SagaMessageType = "ChargePayment"
	ReserveStock   SagaMessageType = "ReserveStock"
	ReserveCourier SagaMessageType = "ReserveCourier"
	ReleaseStock   SagaMessageType = "ReleaseStock"
	RefundPayment  SagaMessageType = "RefundPayment"
)

// Результаты, по которым сервис заказов выбирает следующий шаг
const (
	PaymentCharged             SagaMessageType = "PaymentCharged"
	PaymentDeclined            SagaMessageType = "PaymentDeclined"
	StockReserved              SagaMessageType = "StockReserved"
	StockReservationDeclined   SagaMessageType = "StockReservationDeclined"
	CourierReserved            SagaMessageType = "CourierReserved"
	CourierReservationDeclined SagaMessageType = "CourierReservationDeclined"
	StockReleased              SagaMessageType = "StockReleased"
	PaymentRefunded            SagaMessageType = "PaymentRefunded"
)

// SagaHeader содержит общие поля команды и результатов
// Для ReleaseStock и RefundPayment достаточно этого заголовка
// Участник находит исходный резерв или платёж по OrderID
type SagaHeader struct {
	Version   int             `json:"version"`
	Type      SagaMessageType `json:"type"`
	CommandID string          `json:"command_id"` //UUID шага, одинаковый в команде и ответе
	OrderID   int64           `json:"order_id"`   // ID заказа, общий для всех шагов
}

// ChargePaymentCommand передаёт владельца счёта и сумму списания
type ChargePaymentCommand struct {
	SagaHeader
	UserID int64 `json:"user_id"`
	Amount int64 `json:"amount"` // Сумма в копейках
}

// ReserveStockCommand указывает товар и количество единиц для резерва
type ReserveStockCommand struct {
	SagaHeader
	ProductID int64 `json:"product_id"`
	Quantity  int64 `json:"quantity"`
}

// ReserveCourierCommand указывает конкретный слот курьера
type ReserveCourierCommand struct {
	SagaHeader
	SlotID int64 `json:"slot_id"`
}

// SagaResult сообщает итог команды, при отказе со стороны пользователя Reason будет содержать код причины отказа участника саги
type SagaResult struct {
	SagaHeader
	Reason string `json:"reason,omitempty"`
}
