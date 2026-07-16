package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"food-delivery-monitor/internal/events"
	"github.com/redis/go-redis/v9"
)

type Producer struct {
	client *redis.Client
	stream string
}

func NewProducer(client *redis.Client, stream string) *Producer {
	return &Producer{
		client: client,
		stream: stream,
	}
}

func (p *Producer) Publish(ctx context.Context, env *events.EventEnvelope) (string, error) {
	data, err := json.Marshal(env)
	if err != nil {
		return "", fmt.Errorf("failed to marshal envelope: %w", err)
	}

	id, err := p.client.XAdd(ctx, &redis.XAddArgs{
		Stream: p.stream,
		Values: map[string]interface{}{
			"envelope": string(data),
		},
	}).Result()
	if err != nil {
		return "", fmt.Errorf("failed to XADD to stream: %w", err)
	}

	return id, nil
}

type Handler func(ctx context.Context, env *events.EventEnvelope) error

type Consumer struct {
	client   *redis.Client
	stream   string
	group    string
	consumer string
	logger   *slog.Logger
}

func NewConsumer(client *redis.Client, stream, group, consumer string, logger *slog.Logger) *Consumer {
	if consumer == "" {
		hostname, err := os.Hostname()
		if err != nil {
			hostname = "unknown-host"
		}
		consumer = fmt.Sprintf("%s-%d", hostname, time.Now().UnixNano())
	}
	return &Consumer{
		client:   client,
		stream:   stream,
		group:    group,
		consumer: consumer,
		logger:   logger,
	}
}

func (c *Consumer) EnsureGroup(ctx context.Context) error {
	// Create consumer group starting from the beginning (ID "0") so that if messages
	// were published before the consumer starts, they are not lost.
	err := c.client.XGroupCreateMkStream(ctx, c.stream, c.group, "0").Err()
	if err != nil {
		// If group already exists, return nil
		if strings.Contains(err.Error(), "BUSYGROUP") {
			return nil
		}
		return fmt.Errorf("failed to create consumer group: %w", err)
	}
	return nil
}

func (c *Consumer) Start(ctx context.Context, handler Handler) {
	c.logger.Info("Starting Redis Stream consumer", "stream", c.stream, "group", c.group, "consumer", c.consumer)

	// Start by reading pending messages delivered to this consumer group instance
	readID := "0"

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("Stopping consumer due to context cancellation")
			return
		default:
			streams, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group:    c.group,
				Consumer: c.consumer,
				Streams:  []string{c.stream, readID},
				Count:    10,
				Block:    2 * time.Second,
			}).Result()

			if err != nil {
				if errors.Is(err, redis.Nil) {
					// If we were reading pending messages and hit block/timeout, switch to reading new messages
					if readID == "0" {
						readID = ">"
					}
					continue
				}
				c.logger.Error("Error reading from Redis Stream", "error", err)
				time.Sleep(1 * time.Second) // backoff
				continue
			}

			var processedCount int
			for _, stream := range streams {
				for _, msg := range stream.Messages {
					processedCount++
					c.processMessage(ctx, msg, handler)
				}
			}

			// If we were reading pending messages and found none in the batch, transition to new messages
			if readID == "0" && processedCount == 0 {
				readID = ">"
			}
		}
	}
}

func (c *Consumer) processMessage(ctx context.Context, msg redis.XMessage, handler Handler) {
	val, ok := msg.Values["envelope"].(string)
	if !ok {
		c.logger.Error("Stream message missing 'envelope' payload", "msg_id", msg.ID)
		// ACK corrupt messages so they don't block the stream
		c.client.XAck(ctx, c.stream, c.group, msg.ID)
		return
	}

	var env events.EventEnvelope
	if err := json.Unmarshal([]byte(val), &env); err != nil {
		c.logger.Error("Failed to unmarshal event envelope", "msg_id", msg.ID, "error", err)
		c.client.XAck(ctx, c.stream, c.group, msg.ID)
		return
	}

	// Execute handler to process the event
	err := handler(ctx, &env)
	if err != nil {
		// Log the error. Note that if it's a validation/logical rejection, the handler
		// should handle and log it without returning an error to keep the consumer processing.
		// If it's a database connectivity or system error, we return the error to retry later.
		c.logger.Error("Failed to process event, message will not be ACKed", "eventId", env.EventID, "error", err)
		return
	}

	// ACK on successful processing
	if err := c.client.XAck(ctx, c.stream, c.group, msg.ID).Err(); err != nil {
		c.logger.Error("Failed to ACK stream message", "msg_id", msg.ID, "error", err)
	}
}
