package events

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/google/uuid"
)

type PaymentResult struct {
	EventID      string    `json:"event_id"`
	EventType    string    `json:"event_type"`
	EventVersion int       `json:"event_version"`
	OccurredAt   time.Time `json:"occurred_at"`
	OrderID      int64     `json:"order_id"`
	UserID       int64     `json:"user_id"`
	Amount       int64     `json:"amount"`
	Reason       string    `json:"-"`
}

func DecodePaymentResult(body []byte) (PaymentResult, error) {
	var payload struct {
		PaymentResult
		// сохраняем исходный JSON поля, чтобы отличить отсутствмие от null
		Reason json.RawMessage `json:"reason"`
	}

	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		return PaymentResult{}, fmt.Errorf("не удалось прочитать результат оплаты: %w", err)
	}
	if decoder.Decode(new(any)) != io.EOF {
		return PaymentResult{}, fmt.Errorf("ожидается один JSON-объект")
	}
	result := payload.PaymentResult
	if _, err := uuid.Parse(result.EventID); err != nil || len(result.EventID) != 36 {
		return PaymentResult{}, fmt.Errorf("event_id должен быть UUID")
	}
	if result.EventVersion != 1 || result.OccurredAt.IsZero() {
		return PaymentResult{}, fmt.Errorf("некорректная версия или время события")
	}
	if result.OrderID <= 0 || result.UserID <= 0 || result.Amount <= 0 {
		return PaymentResult{}, fmt.Errorf("order_id, user_id и amount должны быть положительными")
	}

	switch result.EventType {
	case "PaymentSucceeded":
		if payload.Reason != nil {
			return PaymentResult{}, fmt.Errorf("в PaymentSucceeded поле reason должно отсутствовать")
		}
	case "PaymentFailed":
		if err := json.Unmarshal(payload.Reason, &result.Reason); err != nil || result.Reason != "insufficient_funds" {
			return PaymentResult{}, fmt.Errorf("для PaymentFailed ожидатся reason insufficient_funds")
		}
	default:
		return PaymentResult{}, fmt.Errorf("неизвестный тип события %q", result.EventType)
	}
	return result, nil
}
