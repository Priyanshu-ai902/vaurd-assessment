package events

import (
	"encoding/json"
	"time"
)

type EventType string

const (
	OrderCreate       EventType = "order.create"
	OrderUpdateStatus EventType = "order.update.status"
	OrderUpdateItems  EventType = "order.update.items"
)

type Item struct {
	ItemID   string `json:"itemId"`
	Quantity int    `json:"qty"`
}

type OrderCreatePayload struct {
	OrderID      string `json:"orderId"`
	CustomerID   string `json:"customerId"`
	RestaurantID string `json:"restaurantId"`
	Items        []Item `json:"items"`
}

type OrderUpdateStatusPayload struct {
	OrderID string `json:"orderId"`
	Status  string `json:"status"`
}

type OrderUpdateItemsPayload struct {
	OrderID string `json:"orderId"`
	Items   []Item `json:"items"`
}

type EventEnvelope struct {
	EventID   string          `json:"eventId"`
	Type      EventType       `json:"type"`
	Timestamp time.Time       `json:"timestamp"`
	Payload   json.RawMessage `json:"payload"`
}
