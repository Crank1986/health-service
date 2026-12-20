package main

import (
	"fmt"

	"health-service/internal/events"
)

type sagaPhase string

const (
	sagaAwaitingPayment      sagaPhase = "awaiting_payment"
	sagaAwaitingStock        sagaPhase = "awaiting_stock"
	sagaAwaitingCourier      sagaPhase = "awaiting_courier"
	sagaAwaitingStockRelease sagaPhase = "awaiting_stock_release"
	sagaAwaitingRefund       sagaPhase = "awaiting_refund"
	sagaCompleted            sagaPhase = "completed"
	sagaRejected             sagaPhase = "rejected"
)

type sagaTransition struct {
	nextPhase     sagaPhase
	declineReason string
}

func decideSagaTransition(phase sagaPhase, result events.SagaMessageType) (sagaTransition, error) {
	switch {
	case phase == sagaAwaitingPayment && result == events.PaymentCharged:
		return sagaTransition{nextPhase: sagaAwaitingStock}, nil
	case phase == sagaAwaitingPayment && result == events.PaymentDeclined:
		return sagaTransition{
			nextPhase:     sagaRejected,
			declineReason: "insufficient_funds",
		}, nil
	case phase == sagaAwaitingStock && result == events.StockReserved:
		return sagaTransition{nextPhase: sagaAwaitingCourier}, nil
	case phase == sagaAwaitingStock && result == events.StockReservationDeclined:
		return sagaTransition{
			nextPhase:     sagaAwaitingRefund,
			declineReason: "insufficient_stock",
		}, nil
	case phase == sagaAwaitingCourier && result == events.CourierReserved:
		return sagaTransition{nextPhase: sagaCompleted}, nil
	case phase == sagaAwaitingCourier && result == events.CourierReservationDeclined:
		return sagaTransition{
			nextPhase:     sagaAwaitingStockRelease,
			declineReason: "courier_slot_unavailable",
		}, nil
	case phase == sagaAwaitingStockRelease && result == events.StockReleased:
		return sagaTransition{nextPhase: sagaAwaitingRefund}, nil
	case phase == sagaAwaitingRefund && result == events.PaymentRefunded:
		return sagaTransition{nextPhase: sagaRejected}, nil
	default:
		return sagaTransition{}, fmt.Errorf("результат %q не ожидается на этапе %q", result, phase)
	}
}
