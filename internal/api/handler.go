package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"

	"food-delivery-monitor/internal/store"
)

// OrderStore defines the interface for database operations required by the API.
type OrderStore interface {
	GetOrder(ctx context.Context, orderID string) (*store.Order, error)
	ListOrders(ctx context.Context, params store.ListOrdersParams) ([]store.Order, string, error)
}

type Handler struct {
	db     OrderStore
	logger *slog.Logger
}

func NewHandler(db OrderStore, logger *slog.Logger) *Handler {
	return &Handler{
		db:     db,
		logger: logger,
	}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /orders", h.ListOrders)
	mux.HandleFunc("GET /orders/{orderId}", h.GetOrder)
	mux.HandleFunc("GET /healthz", h.Healthz)
}

func (h *Handler) ListOrders(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()

	limit := 10
	if limitStr := q.Get("limit"); limitStr != "" {
		if val, err := strconv.Atoi(limitStr); err == nil {
			limit = val
		}
	}

	params := store.ListOrdersParams{
		Status: q.Get("status"),
		SortBy: q.Get("sortBy"),
		Order:  q.Get("order"),
		Limit:  limit,
		Cursor: q.Get("cursor"),
	}

	orders, nextCursor, err := h.db.ListOrders(r.Context(), params)
	if err != nil {
		h.logger.Error("Failed to list orders", "error", err)
		h.error(w, http.StatusBadRequest, err.Error())
		return
	}

	if orders == nil {
		orders = []store.Order{}
	}

	h.json(w, http.StatusOK, map[string]interface{}{
		"orders":     orders,
		"nextCursor": nextCursor,
	})
}

func (h *Handler) GetOrder(w http.ResponseWriter, r *http.Request) {
	orderID := r.PathValue("orderId")
	if orderID == "" {
		h.error(w, http.StatusBadRequest, "orderId is required")
		return
	}

	ord, err := h.db.GetOrder(r.Context(), orderID)
	if err != nil {
		h.logger.Error("Failed to retrieve order", "orderId", orderID, "error", err)
		h.error(w, http.StatusInternalServerError, "Internal server error")
		return
	}

	if ord == nil {
		h.error(w, http.StatusNotFound, "Order not found")
		return
	}

	h.json(w, http.StatusOK, ord)
}

func (h *Handler) Healthz(w http.ResponseWriter, r *http.Request) {
	h.json(w, http.StatusOK, map[string]string{"status": "healthy"})
}

func (h *Handler) json(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		h.logger.Error("Failed to serialize response", "error", err)
	}
}

func (h *Handler) error(w http.ResponseWriter, status int, msg string) {
	h.json(w, status, map[string]string{"error": msg})
}
