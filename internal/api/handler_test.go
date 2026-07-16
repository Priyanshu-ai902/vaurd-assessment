package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"food-delivery-monitor/internal/store"
)

type mockStore struct {
	getOrderFn   func(ctx context.Context, orderID string) (*store.Order, error)
	listOrdersFn func(ctx context.Context, params store.ListOrdersParams) ([]store.Order, string, error)
}

func (m *mockStore) GetOrder(ctx context.Context, orderID string) (*store.Order, error) {
	return m.getOrderFn(ctx, orderID)
}

func (m *mockStore) ListOrders(ctx context.Context, params store.ListOrdersParams) ([]store.Order, string, error) {
	return m.listOrdersFn(ctx, params)
}

func TestGetOrder_NotFound(t *testing.T) {
	mock := &mockStore{
		getOrderFn: func(ctx context.Context, orderID string) (*store.Order, error) {
			return nil, nil // Not found
		},
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	handler := NewHandler(mock, logger)

	req := httptest.NewRequest("GET", "/orders/123", nil)
	req.SetPathValue("orderId", "123") // Go 1.22+ wildcard path value assignment

	w := httptest.NewRecorder()
	handler.GetOrder(w, req)

	resp := w.Result()
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expected status 404, got %d", resp.StatusCode)
	}

	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body["error"] != "Order not found" {
		t.Errorf("expected error 'Order not found', got %q", body["error"])
	}
}

func TestGetOrder_Found(t *testing.T) {
	mockTime := time.Now().Truncate(time.Millisecond)
	mock := &mockStore{
		getOrderFn: func(ctx context.Context, orderID string) (*store.Order, error) {
			return &store.Order{
				OrderID:     "123",
				CustomerID:  "cust-1",
				LastUpdated: mockTime,
				Status:      "Received",
			}, nil
		},
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	handler := NewHandler(mock, logger)

	req := httptest.NewRequest("GET", "/orders/123", nil)
	req.SetPathValue("orderId", "123")

	w := httptest.NewRecorder()
	handler.GetOrder(w, req)

	resp := w.Result()
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var ord store.Order
	if err := json.NewDecoder(resp.Body).Decode(&ord); err != nil {
		t.Fatal(err)
	}
	if ord.OrderID != "123" || ord.CustomerID != "cust-1" || ord.Status != "Received" {
		t.Errorf("unexpected order response: %+v", ord)
	}
}
