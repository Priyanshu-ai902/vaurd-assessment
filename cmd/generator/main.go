package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"food-delivery-monitor/internal/events"
	"food-delivery-monitor/internal/orderstate"
	"food-delivery-monitor/internal/stream"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type localOrder struct {
	id     string
	status orderstate.Status
}

var (
	menuItems     = []string{"burger", "pizza", "sushi", "tacos", "salad", "pasta", "fries", "shake"}
	customerIDs   = []string{"cust-101", "cust-102", "cust-103", "cust-104"}
	restaurantIDs = []string{"rest-starbucks", "rest-dominos", "rest-subway", "rest-wafflehouse"}
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	// Load configuration
	redisURL := getEnv("REDIS_URL", "redis://localhost:6379")
	streamName := getEnv("STREAM_NAME", "order_events")

	epsStr := getEnv("EVENTS_PER_SECOND", "2.0")
	eventsPerSecond, err := strconv.ParseFloat(epsStr, 64)
	if err != nil {
		logger.Error("Invalid EVENTS_PER_SECOND, defaulting to 2.0", "val", epsStr)
		eventsPerSecond = 2.0
	}

	logger.Info("Starting event generator",
		"redis_url", redisURL,
		"stream", streamName,
		"rate_limit_eps", eventsPerSecond,
	)

	// Connect to Redis
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		logger.Error("Failed to parse Redis URL", "error", err)
		os.Exit(1)
	}

	redisClient := redis.NewClient(opts)
	defer redisClient.Close()

	// Ping Redis to ensure connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := redisClient.Ping(ctx).Err(); err != nil {
		logger.Error("Failed to connect to Redis", "error", err)
		os.Exit(1)
	}

	producer := stream.NewProducer(redisClient, streamName)

	// Setup shutdown handler
	shutdownCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// In-memory simulator lists
	var activeOrders []localOrder
	var publishedEvents []events.EventEnvelope

	ticker := time.NewTicker(time.Duration(float64(time.Second) / eventsPerSecond))
	defer ticker.Stop()

	// Seed random number generator
	rand.Seed(time.Now().UnixNano())

	for {
		select {
		case <-shutdownCtx.Done():
			logger.Info("Shutting down event generator...")
			return
		case <-ticker.C:
			// 1. Roll to decide if we emit a duplicate event (5% chance)
			if len(publishedEvents) > 0 && rand.Float64() < 0.05 {
				oldEvt := publishedEvents[rand.Intn(len(publishedEvents))]
				logger.Info("Emitting duplicate event (idempotency test)", "eventId", oldEvt.EventID, "type", oldEvt.Type)
				_, err := producer.Publish(shutdownCtx, &oldEvt)
				if err != nil {
					logger.Error("Failed to publish duplicate event", "error", err)
				}
				continue
			}

			// 2. Roll to decide if we emit an out-of-order update event (5% chance)
			if rand.Float64() < 0.05 {
				// Emit status or items update for an order ID that hasn't been created yet
				uncreatedOrderID := uuid.NewString()
				var envelope events.EventEnvelope
				envelope.EventID = uuid.NewString()
				envelope.Timestamp = time.Now()

				if rand.Float64() < 0.5 {
					envelope.Type = events.OrderUpdateStatus
					payload := events.OrderUpdateStatusPayload{
						OrderID: uncreatedOrderID,
						Status:  string(orderstate.Preparing), // Directly to preparing
					}
					envelope.Payload, _ = json.Marshal(payload)
					logger.Info("Emitting out-of-order status update for uncreated order", "orderId", uncreatedOrderID, "eventId", envelope.EventID)
				} else {
					envelope.Type = events.OrderUpdateItems
					payload := events.OrderUpdateItemsPayload{
						OrderID: uncreatedOrderID,
						Items:   randomItems(),
					}
					envelope.Payload, _ = json.Marshal(payload)
					logger.Info("Emitting out-of-order items update for uncreated order", "orderId", uncreatedOrderID, "eventId", envelope.EventID)
				}

				_, err := producer.Publish(shutdownCtx, &envelope)
				if err != nil {
					logger.Error("Failed to publish out-of-order event", "error", err)
				}

				// Record in publishedEvents to allow duplicates later
				publishedEvents = append(publishedEvents, envelope)
				if len(publishedEvents) > 100 {
					publishedEvents = publishedEvents[1:] // Limit history size
				}
				continue
			}

			// 3. Normal flow: Roll for Create (20% or if no active orders exist to update)
			if len(activeOrders) == 0 || rand.Float64() < 0.20 {
				// CREATE EVENT
				newOrderID := uuid.NewString()
				envelope := events.EventEnvelope{
					EventID:   uuid.NewString(),
					Type:      events.OrderCreate,
					Timestamp: time.Now(),
				}
				payload := events.OrderCreatePayload{
					OrderID:      newOrderID,
					CustomerID:   customerIDs[rand.Intn(len(customerIDs))],
					RestaurantID: restaurantIDs[rand.Intn(len(restaurantIDs))],
					Items:        randomItems(),
				}
				envelope.Payload, _ = json.Marshal(payload)

				logger.Info("Emitting order.create event", "orderId", newOrderID, "eventId", envelope.EventID)
				_, err := producer.Publish(shutdownCtx, &envelope)
				if err != nil {
					logger.Error("Failed to publish create event", "error", err)
					continue
				}

				activeOrders = append(activeOrders, localOrder{id: newOrderID, status: orderstate.Received})
				publishedEvents = append(publishedEvents, envelope)
			} else {
				// UPDATE EVENT
				idx := rand.Intn(len(activeOrders))
				ord := &activeOrders[idx]

				envelope := events.EventEnvelope{
					EventID:   uuid.NewString(),
					Timestamp: time.Now(),
				}

				// Decide status update vs items update
				if rand.Float64() < 0.5 {
					envelope.Type = events.OrderUpdateStatus
					var nextStatus orderstate.Status

					// Decide next status or occasionally inject invalid transition
					if rand.Float64() < 0.10 {
						// Invalid transition: Completing a Cancelled order or Cancelling a Complete order
						if ord.status == orderstate.Complete {
							nextStatus = orderstate.Cancelled
						} else {
							nextStatus = orderstate.Received // Transitioning back to Received is invalid from Preparing/Complete
						}
					} else {
						// Valid transitions
						switch ord.status {
						case orderstate.Received:
							if rand.Float64() < 0.85 {
								nextStatus = orderstate.Preparing
							} else {
								nextStatus = orderstate.Cancelled
							}
						case orderstate.Preparing:
							if rand.Float64() < 0.85 {
								nextStatus = orderstate.Complete
							} else {
								nextStatus = orderstate.Cancelled
							}
						default:
							// Complete or Cancelled orders are terminal - keep them terminal unless injecting invalid
							continue
						}
					}

					payload := events.OrderUpdateStatusPayload{
						OrderID: ord.id,
						Status:  string(nextStatus),
					}
					envelope.Payload, _ = json.Marshal(payload)

					logger.Info("Emitting order.update.status event", "orderId", ord.id, "status", nextStatus, "eventId", envelope.EventID)
					_, err := producer.Publish(shutdownCtx, &envelope)
					if err != nil {
						logger.Error("Failed to publish status update event", "error", err)
						continue
					}

					// Update local status tracking (only if we intended it to be valid)
					if orderstate.IsValidTransition(ord.status, nextStatus) {
						ord.status = nextStatus
					}
				} else {
					envelope.Type = events.OrderUpdateItems
					payload := events.OrderUpdateItemsPayload{
						OrderID: ord.id,
						Items:   randomItems(),
					}
					envelope.Payload, _ = json.Marshal(payload)

					logger.Info("Emitting order.update.items event", "orderId", ord.id, "eventId", envelope.EventID)
					_, err := producer.Publish(shutdownCtx, &envelope)
					if err != nil {
						logger.Error("Failed to publish items update event", "error", err)
						continue
					}
				}

				publishedEvents = append(publishedEvents, envelope)
			}

			// Keep in-memory structures capped in size
			if len(activeOrders) > 100 {
				activeOrders = activeOrders[1:]
			}
			if len(publishedEvents) > 100 {
				publishedEvents = publishedEvents[1:]
			}
		}
	}
}

func randomItem() events.Item {
	return events.Item{
		ItemID:   menuItems[rand.Intn(len(menuItems))],
		Quantity: rand.Intn(3) + 1,
	}
}

func randomItems() []events.Item {
	n := rand.Intn(3) + 1
	items := make([]events.Item, n)
	for i := 0; i < n; i++ {
		items[i] = randomItem()
	}
	return items
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}
