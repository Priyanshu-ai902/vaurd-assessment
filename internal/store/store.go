package store

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"food-delivery-monitor/internal/events"
	"food-delivery-monitor/internal/orderstate"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(ctx context.Context, connStr string) (*Store, error) {
	config, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse connection string: %w", err)
	}

	// Sane defaults for connection pooling
	config.MaxConns = 20
	config.MinConns = 2
	config.MaxConnLifetime = 30 * time.Minute
	config.MaxConnIdleTime = 15 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create connection pool: %w", err)
	}

	// Verify connection
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	return &Store{pool: pool}, nil
}

func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

// RunMigrations runs schema initialization.
// We define the SQL schema inline to ensure compilation safety and zero external tool dependency.
func (s *Store) RunMigrations(ctx context.Context) error {
	schema := `
	CREATE TABLE IF NOT EXISTS processed_events (
		event_id VARCHAR(64) PRIMARY KEY,
		processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);

	CREATE TABLE IF NOT EXISTS orders (
		order_id VARCHAR(64) PRIMARY KEY,
		customer_id VARCHAR(255),
		restaurant_id VARCHAR(255),
		items JSONB NOT NULL DEFAULT '[]'::jsonb,
		status VARCHAR(50) NOT NULL,
		last_event_id VARCHAR(64) NOT NULL,
		last_updated TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		version INTEGER NOT NULL DEFAULT 1,
		is_placeholder BOOLEAN NOT NULL DEFAULT FALSE
	);

	CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
	CREATE INDEX IF NOT EXISTS idx_orders_last_updated ON orders(last_updated);
	`
	_, err := s.pool.Exec(ctx, schema)
	if err != nil {
		return fmt.Errorf("failed to execute migrations: %w", err)
	}
	return nil
}

// ProcessEvent processes an order event envelope inside a transaction.
// It returns a boolean indicating whether the event was processed (true) or was a duplicate (false).
func (s *Store) ProcessEvent(ctx context.Context, env *events.EventEnvelope) (bool, error) {
	// 1. Begin transaction
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// 2. Check and enforce global event idempotency
	res, err := tx.Exec(ctx, "INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING", env.EventID)
	if err != nil {
		return false, fmt.Errorf("failed to check idempotency: %w", err)
	}
	if res.RowsAffected() == 0 {
		// Duplicate event (already processed)
		return false, nil
	}

	// 3. Extract order ID from payload based on event type
	var orderID string
	switch env.Type {
	case events.OrderCreate:
		var p events.OrderCreatePayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return false, fmt.Errorf("failed to parse OrderCreate payload: %w", err)
		}
		orderID = p.OrderID
	case events.OrderUpdateStatus:
		var p events.OrderUpdateStatusPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return false, fmt.Errorf("failed to parse OrderUpdateStatus payload: %w", err)
		}
		orderID = p.OrderID
	case events.OrderUpdateItems:
		var p events.OrderUpdateItemsPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return false, fmt.Errorf("failed to parse OrderUpdateItems payload: %w", err)
		}
		orderID = p.OrderID
	default:
		return false, fmt.Errorf("unknown event type: %s", env.Type)
	}

	if orderID == "" {
		return false, fmt.Errorf("missing orderId in payload")
	}

	// 4. Acquire database row/logical locking for the order ID.
	// We use Postgres advisory xact locks based on a hash of the order ID. This prevents race conditions
	// when inserting new orders (creating placeholders or real orders concurrently) without requiring a pre-existing row.
	_, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", orderID)
	if err != nil {
		return false, fmt.Errorf("failed to acquire advisory lock: %w", err)
	}

	// 5. Query existing order (if any)
	var ord Order
	var itemsBytes []byte
	err = tx.QueryRow(ctx, `
		SELECT order_id, customer_id, restaurant_id, items, status, last_event_id, last_updated, created_at, version, is_placeholder 
		FROM orders WHERE order_id = $1
	`, orderID).Scan(
		&ord.OrderID, &ord.CustomerID, &ord.RestaurantID, &itemsBytes, &ord.Status,
		&ord.LastEventID, &ord.LastUpdated, &ord.CreatedAt, &ord.Version, &ord.IsPlaceholder,
	)

	exists := true
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			exists = false
		} else {
			return false, fmt.Errorf("failed to select order: %w", err)
		}
	} else {
		// Parse items JSON
		if len(itemsBytes) > 0 {
			if err := json.Unmarshal(itemsBytes, &ord.Items); err != nil {
				return false, fmt.Errorf("failed to unmarshal items: %w", err)
			}
		}
	}

	// 6. Handle event type payload updates
	now := time.Now()
	switch env.Type {
	case events.OrderCreate:
		var p events.OrderCreatePayload
		_ = json.Unmarshal(env.Payload, &p) // Already validated

		itemsJSON, err := json.Marshal(p.Items)
		if err != nil {
			return false, fmt.Errorf("failed to marshal items: %w", err)
		}

		if !exists {
			// Brand new order, standard creation
			_, err = tx.Exec(ctx, `
				INSERT INTO orders (order_id, customer_id, restaurant_id, items, status, last_event_id, last_updated, created_at, version, is_placeholder)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1, FALSE)
			`, orderID, p.CustomerID, p.RestaurantID, itemsJSON, string(orderstate.Received), env.EventID, env.Timestamp, now)
			if err != nil {
				return false, fmt.Errorf("failed to insert order: %w", err)
			}
		} else {
			// Reconciling a placeholder
			// The update might have arrived earlier (last-write-wins logic checks timestamp for updating items and status).
			// However, customer_id and restaurant_id are set only on create, so we populate them now.
			updateStatusAndItems := env.Timestamp.After(ord.LastUpdated)

			status := ord.Status
			items := itemsBytes
			lastUpdated := ord.LastUpdated

			if updateStatusAndItems {
				// Under standard flow, transition placeholder status (if it was empty) to Received
				// Or check state machine transitions. Since the order is now created, we validate the status transition
				// if there was an existing status (e.g. from an out-of-order status update, which might be Preparing).
				// If status update is newer, we keep the newer status.
				// If the incoming create event is newer (unlikely but possible), we set status to Received.
				// Wait! If the incoming create event is newer (T_create > T_placeholder_update), we transition.
				if ord.Status == "" {
					status = string(orderstate.Received)
				} else {
					// Validate transition from current placeholder status to Received
					// If the status update was older, we transition to Received. If newer, we keep the newer one.
					// If updateStatusAndItems is true, it means create event is newer than the placeholder event.
					// So the status transition from current (e.g. Preparing) to Received must be evaluated.
					// Wait, is Preparing -> Received valid? No! State machine says no.
					// In this case, we reject status transition or keep the existing status as a fallback.
					// For reconciliation, it's safer to keep the status update status if it exists, or validate it.
					// Let's validate:
					if err := orderstate.ValidateTransition(orderstate.Status(ord.Status), orderstate.Received); err != nil {
						// Keep current status if transition is invalid (e.g. Preparing -> Received is invalid, so keep Preparing)
						status = ord.Status
					} else {
						status = string(orderstate.Received)
					}
				}
				items = itemsJSON
				lastUpdated = env.Timestamp
			}

			_, err = tx.Exec(ctx, `
				UPDATE orders 
				SET customer_id = $1, restaurant_id = $2, items = $3, status = $4, last_event_id = $5, last_updated = $6, is_placeholder = FALSE, version = version + 1
				WHERE order_id = $7
			`, p.CustomerID, p.RestaurantID, items, status, env.EventID, lastUpdated, orderID)
			if err != nil {
				return false, fmt.Errorf("failed to reconcile order: %w", err)
			}
		}

	case events.OrderUpdateStatus:
		var p events.OrderUpdateStatusPayload
		_ = json.Unmarshal(env.Payload, &p) // Already validated

		newStatus := orderstate.Status(p.Status)

		if !exists {
			// Out-of-order status update. Create placeholder.
			// Mark is_placeholder = true, status = event.status, items = []
			_, err = tx.Exec(ctx, `
				INSERT INTO orders (order_id, customer_id, restaurant_id, items, status, last_event_id, last_updated, created_at, version, is_placeholder)
				VALUES ($1, '', '', '[]'::jsonb, $2, $3, $4, $5, 1, TRUE)
			`, orderID, string(newStatus), env.EventID, env.Timestamp, now)
			if err != nil {
				return false, fmt.Errorf("failed to insert placeholder status: %w", err)
			}
		} else {
			// Order exists (could be placeholder or fully created)
			// Check if incoming event is newer (last-write-wins)
			if env.Timestamp.After(ord.LastUpdated) {
				// Validate state transition
				// Note: if order was placeholder status (e.g. empty or already set), check transition.
				oldStatus := orderstate.Status(ord.Status)
				if err := orderstate.ValidateTransition(oldStatus, newStatus); err != nil {
					return false, fmt.Errorf("failed to apply status update: %w", err)
				}

				_, err = tx.Exec(ctx, `
					UPDATE orders 
					SET status = $1, last_event_id = $2, last_updated = $3, version = version + 1
					WHERE order_id = $4
				`, string(newStatus), env.EventID, env.Timestamp, orderID)
				if err != nil {
					return false, fmt.Errorf("failed to update status: %w", err)
				}
			} else {
				// Older event, ignore status update (last-write-wins)
				// We still commit the processed event ID so we don't re-process
			}
		}

	case events.OrderUpdateItems:
		var p events.OrderUpdateItemsPayload
		_ = json.Unmarshal(env.Payload, &p) // Already validated

		itemsJSON, err := json.Marshal(p.Items)
		if err != nil {
			return false, fmt.Errorf("failed to marshal items: %w", err)
		}

		if !exists {
			// Out-of-order items update. Create placeholder.
			// Mark is_placeholder = true, status = "" (empty or Received), items = event.items
			_, err = tx.Exec(ctx, `
				INSERT INTO orders (order_id, customer_id, restaurant_id, items, status, last_event_id, last_updated, created_at, version, is_placeholder)
				VALUES ($1, '', '', $2, '', $3, $4, $5, 1, TRUE)
			`, orderID, itemsJSON, env.EventID, env.Timestamp, now)
			if err != nil {
				return false, fmt.Errorf("failed to insert placeholder items: %w", err)
			}
		} else {
			// Order exists (placeholder or fully created)
			if env.Timestamp.After(ord.LastUpdated) {
				_, err = tx.Exec(ctx, `
					UPDATE orders 
					SET items = $1, last_event_id = $2, last_updated = $3, version = version + 1
					WHERE order_id = $4
				`, itemsJSON, env.EventID, env.Timestamp, orderID)
				if err != nil {
					return false, fmt.Errorf("failed to update items: %w", err)
				}
			} else {
				// Older event, ignore items update (last-write-wins)
			}
		}
	}

	// 7. Commit transaction
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("failed to commit transaction: %w", err)
	}

	return true, nil
}

// GetOrder retrieves a single order by its ID.
func (s *Store) GetOrder(ctx context.Context, orderID string) (*Order, error) {
	var ord Order
	var itemsBytes []byte
	err := s.pool.QueryRow(ctx, `
		SELECT order_id, customer_id, restaurant_id, items, status, last_event_id, last_updated, created_at, version, is_placeholder 
		FROM orders WHERE order_id = $1
	`, orderID).Scan(
		&ord.OrderID, &ord.CustomerID, &ord.RestaurantID, &itemsBytes, &ord.Status,
		&ord.LastEventID, &ord.LastUpdated, &ord.CreatedAt, &ord.Version, &ord.IsPlaceholder,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil // not found
		}
		return nil, fmt.Errorf("failed to query order: %w", err)
	}

	if len(itemsBytes) > 0 {
		if err := json.Unmarshal(itemsBytes, &ord.Items); err != nil {
			return nil, fmt.Errorf("failed to unmarshal items: %w", err)
		}
	}

	return &ord, nil
}

// ListOrdersParams defines parameters for querying the orders database.
type ListOrdersParams struct {
	Status  string
	SortBy  string // "lastUpdated" or "createdAt"
	Order   string // "ASC" or "DESC"
	Limit   int
	Cursor  string
}

// ListOrders returns a paginated list of orders matching the criteria, and the next cursor string.
func (s *Store) ListOrders(ctx context.Context, params ListOrdersParams) ([]Order, string, error) {
	// Set default sorting
	sortByCol := "last_updated"
	if params.SortBy == "createdAt" {
		sortByCol = "created_at"
	} else if params.SortBy == "lastUpdated" {
		sortByCol = "last_updated"
	} else if params.SortBy != "" {
		return nil, "", fmt.Errorf("invalid sortBy parameter: %s", params.SortBy)
	}

	orderDir := "DESC"
	if strings.ToUpper(params.Order) == "ASC" {
		orderDir = "ASC"
	} else if strings.ToUpper(params.Order) == "DESC" {
		orderDir = "DESC"
	} else if params.Order != "" {
		return nil, "", fmt.Errorf("invalid order parameter: %s", params.Order)
	}

	// Set default limit
	limit := 10
	if params.Limit > 0 {
		limit = params.Limit
	}
	if limit > 100 {
		limit = 100 // Prevent excessively large pages
	}

	// Parse Cursor
	cursorTime, cursorID, err := decodeCursor(params.Cursor)
	if err != nil {
		return nil, "", err
	}

	// Build query dynamically
	var conditions []string
	var args []interface{}
	argCount := 1

	if params.Status != "" {
		conditions = append(conditions, fmt.Sprintf("status = $%d", argCount))
		args = append(args, params.Status)
		argCount++
	}

	if !cursorTime.IsZero() && cursorID != "" {
		// Cursor condition depends on sorting order direction
		// e.g. for DESC: (last_updated, order_id) < (cursor_time, cursor_id)
		// which expands to: last_updated < cursor_time OR (last_updated = cursor_time AND order_id < cursor_id)
		operator := "<"
		if orderDir == "ASC" {
			operator = ">"
		}
		conditions = append(conditions, fmt.Sprintf(
			"(%s, order_id) %s ($%d, $%d)",
			sortByCol, operator, argCount, argCount+1,
		))
		args = append(args, cursorTime, cursorID)
		argCount += 2
	}

	whereClause := ""
	if len(conditions) > 0 {
		whereClause = "WHERE " + strings.Join(conditions, " AND ")
	}

	// We fetch limit + 1 records to check if there is a next page
	query := fmt.Sprintf(`
		SELECT order_id, customer_id, restaurant_id, items, status, last_event_id, last_updated, created_at, version, is_placeholder
		FROM orders
		%s
		ORDER BY %s %s, order_id %s
		LIMIT $%d
	`, whereClause, sortByCol, orderDir, orderDir, argCount)
	args = append(args, limit+1)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("failed to query orders: %w", err)
	}
	defer rows.Close()

	var orders []Order
	for rows.Next() {
		var ord Order
		var itemsBytes []byte
		err := rows.Scan(
			&ord.OrderID, &ord.CustomerID, &ord.RestaurantID, &itemsBytes, &ord.Status,
			&ord.LastEventID, &ord.LastUpdated, &ord.CreatedAt, &ord.Version, &ord.IsPlaceholder,
		)
		if err != nil {
			return nil, "", fmt.Errorf("failed to scan order row: %w", err)
		}
		if len(itemsBytes) > 0 {
			if err := json.Unmarshal(itemsBytes, &ord.Items); err != nil {
				return nil, "", fmt.Errorf("failed to unmarshal items: %w", err)
			}
		}
		orders = append(orders, ord)
	}

	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("rows scan error: %w", err)
	}

	// Determine next cursor
	nextCursor := ""
	if len(orders) > limit {
		// We have a next page! Pop the extra record we fetched.
		lastOrd := orders[limit-1]
		orders = orders[:limit]
		
		// Encode cursor based on selected sort column
		var cursorRefTime time.Time
		if sortByCol == "created_at" {
			cursorRefTime = lastOrd.CreatedAt
		} else {
			cursorRefTime = lastOrd.LastUpdated
		}
		nextCursor = encodeCursor(cursorRefTime, lastOrd.OrderID)
	}

	return orders, nextCursor, nil
}

// Helper functions for Cursor base64 encoding/decoding

func decodeCursor(cursorStr string) (time.Time, string, error) {
	if cursorStr == "" {
		return time.Time{}, "", nil
	}
	data, err := base64.StdEncoding.DecodeString(cursorStr)
	if err != nil {
		return time.Time{}, "", fmt.Errorf("invalid cursor base64: %w", err)
	}
	parts := strings.SplitN(string(data), ",", 2)
	if len(parts) != 2 {
		return time.Time{}, "", fmt.Errorf("invalid cursor format")
	}
	t, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return time.Time{}, "", fmt.Errorf("invalid cursor time parsing: %w", err)
	}
	return t, parts[1], nil
}

func encodeCursor(t time.Time, id string) string {
	str := fmt.Sprintf("%s,%s", t.Format(time.RFC3339Nano), id)
	return base64.StdEncoding.EncodeToString([]byte(str))
}
