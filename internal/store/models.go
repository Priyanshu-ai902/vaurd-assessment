package store

import (
	"time"

	"food-delivery-monitor/internal/events"
)

type Order struct {
	OrderID       string        `json:"orderId"`
	CustomerID    string        `json:"customerId"`
	RestaurantID  string        `json:"restaurantId"`
	Items         []events.Item `json:"items"`
	Status        string        `json:"status"`
	LastEventID   string        `json:"lastEventId"`
	LastUpdated   time.Time     `json:"lastUpdated"`
	CreatedAt     time.Time     `json:"createdAt"`
	Version       int           `json:"version"`
	IsPlaceholder bool          `json:"isPlaceholder"`
}
