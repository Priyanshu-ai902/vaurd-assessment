package store

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"food-delivery-monitor/internal/events"
	"food-delivery-monitor/internal/orderstate"
)

func TestStore_Integration(t *testing.T) {
	connStr := os.Getenv("TEST_DATABASE_URL")
	if connStr == "" {
		connStr = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	s, err := NewStore(ctx, connStr)
	if err != nil {
		t.Skipf("Postgres is not running or connection failed: %v. Skipping integration test.", err)
		return
	}
	defer s.Close()

	// Clear out any old test tables to isolate the test runs, then run migrations
	_, _ = s.pool.Exec(ctx, "DROP TABLE IF EXISTS processed_events; DROP TABLE IF EXISTS orders;")
	err = s.RunMigrations(ctx)
	if err != nil {
		t.Fatalf("failed to run migrations: %v", err)
	}

	orderID := "test-order-1"

	// 1. Test Out-of-order Status Update (Arrives before Create)
	statusEvt := events.EventEnvelope{
		EventID:   "evt-status-1",
		Type:      events.OrderUpdateStatus,
		Timestamp: time.Now().Add(-5 * time.Minute), // T2
	}
	statusPayload := events.OrderUpdateStatusPayload{
		OrderID: orderID,
		Status:  string(orderstate.Preparing),
	}
	statusEvt.Payload, _ = json.Marshal(statusPayload)

	processed, err := s.ProcessEvent(ctx, &statusEvt)
	if err != nil {
		t.Fatalf("failed to process out-of-order status update: %v", err)
	}
	if !processed {
		t.Error("expected event to be processed")
	}

	// Verify placeholder exists
	ord, err := s.GetOrder(ctx, orderID)
	if err != nil {
		t.Fatalf("failed to get order: %v", err)
	}
	if ord == nil {
		t.Fatal("expected order placeholder to exist")
	}
	if !ord.IsPlaceholder {
		t.Error("expected order to be marked as placeholder")
	}
	if ord.Status != string(orderstate.Preparing) {
		t.Errorf("expected status Preparing, got %s", ord.Status)
	}
	if ord.CustomerID != "" {
		t.Errorf("expected customer ID to be empty, got %s", ord.CustomerID)
	}

	// 2. Test Idempotency (Re-send the same status update event)
	processed, err = s.ProcessEvent(ctx, &statusEvt)
	if err != nil {
		t.Fatalf("failed to process duplicate event: %v", err)
	}
	if processed {
		t.Error("expected duplicate event to be ignored (returned false)")
	}

	// 3. Test Create Event Arrival (Reconciliation)
	createEvt := events.EventEnvelope{
		EventID:   "evt-create-1",
		Type:      events.OrderCreate,
		Timestamp: time.Now().Add(-10 * time.Minute), // T1 (older than status update T2)
	}
	createPayload := events.OrderCreatePayload{
		OrderID:      orderID,
		CustomerID:   "cust-abc",
		RestaurantID: "rest-xyz",
		Items: []events.Item{
			{ItemID: "burger", Quantity: 2},
		},
	}
	createEvt.Payload, _ = json.Marshal(createPayload)

	processed, err = s.ProcessEvent(ctx, &createEvt)
	if err != nil {
		t.Fatalf("failed to process create event: %v", err)
	}
	if !processed {
		t.Error("expected create event to be processed")
	}

	// Verify order is reconciled
	ord, err = s.GetOrder(ctx, orderID)
	if err != nil {
		t.Fatalf("failed to get order: %v", err)
	}
	if ord.IsPlaceholder {
		t.Error("expected order to no longer be a placeholder")
	}
	if ord.CustomerID != "cust-abc" || ord.RestaurantID != "rest-xyz" {
		t.Errorf("expected customer/restaurant ID to be populated, got %s/%s", ord.CustomerID, ord.RestaurantID)
	}
	// The status should STILL be Preparing, since T2 (status update) > T1 (create event). Last-write-wins!
	if ord.Status != string(orderstate.Preparing) {
		t.Errorf("expected status to remain Preparing (newer timestamp), got %s", ord.Status)
	}

	// 4. Test state machine invalid transitions rejection (e.g. Preparing -> Received)
	invalidEvt := events.EventEnvelope{
		EventID:   "evt-invalid-status",
		Type:      events.OrderUpdateStatus,
		Timestamp: time.Now(), // T3 (newer)
	}
	invalidPayload := events.OrderUpdateStatusPayload{
		OrderID: orderID,
		Status:  string(orderstate.Received), // invalid transition from Preparing
	}
	invalidEvt.Payload, _ = json.Marshal(invalidPayload)

	_, err = s.ProcessEvent(ctx, &invalidEvt)
	if err == nil {
		t.Error("expected invalid transition to return an error")
	} else if !errors.Is(err, orderstate.ErrInvalidTransition) && !strings.Contains(err.Error(), "invalid status transition") {
		t.Errorf("expected ErrInvalidTransition, got %v", err)
	}
}
