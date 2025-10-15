package consumer

import (
	"context"
	"sync"
	"time"

	"github.com/hivemindd/kit/queue"
	"github.com/hivemindd/search-service/config"
	"github.com/hivemindd/search-service/internal/types"
	"go.uber.org/zap"
)

type Consumer struct {
	queue    *queue.RabbitQueue
	config   *config.Config
	logger   *zap.Logger
	handlers *EventHandlers

	// Synchronization for testing
	wg     *sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

// ConsumerOption configures the consumer
type ConsumerOption func(*Consumer)

// WithQueue sets a custom queue (for testing)
func WithQueue(q *queue.RabbitQueue) ConsumerOption {
	return func(c *Consumer) { c.queue = q }
}

// WithWaitGroup sets a custom wait group (for testing)
func WithWaitGroup(wg *sync.WaitGroup) ConsumerOption {
	return func(c *Consumer) { c.wg = wg }
}

// WithContext sets a custom context and cancel function (for testing)
func WithContext(ctx context.Context, cancel context.CancelFunc) ConsumerOption {
	return func(c *Consumer) {
		c.ctx = ctx
		c.cancel = cancel
	}
}

// NewConsumer creates a new consumer with optional configuration
func NewConsumer(q *queue.RabbitQueue, conf *config.Config, logger *zap.Logger, handlers *EventHandlers, opts ...ConsumerOption) *Consumer {
	ctx, cancel := context.WithCancel(context.Background())

	consumer := &Consumer{
		queue:    q,
		config:   conf,
		logger:   logger,
		handlers: handlers,
		wg:       &sync.WaitGroup{},
		ctx:      ctx,
		cancel:   cancel,
	}

	// Apply options
	for _, opt := range opts {
		opt(consumer)
	}

	return consumer
}

func (c *Consumer) Start(ctx context.Context) error {
	if c.logger != nil {
		c.logger.Info("Starting RabbitMQ consumers")
	}
	if err := c.startEventConsumers(ctx); err != nil {
		return err
	}
	time.Sleep(1 * time.Second)
	if c.logger != nil {
		c.logger.Info("All RabbitMQ consumers started successfully")
	}
	return nil
}

func (c *Consumer) startEventConsumers(ctx context.Context) error {
	// Handle nil config
	if c.config == nil {
		return nil
	}

	queues := map[string]types.ConsumerHandler{
		c.config.Rabbit.UserProfileEventsQueue: c.handlers.HandleUserProfile,
		c.config.Rabbit.PostProfileEventsQueue: c.handlers.HandlePost,
		c.config.Rabbit.HiveEventsQueue:        c.handlers.HandleHive,
		c.config.Rabbit.HoneycombEventsQueue:   c.handlers.HandleHoneycomb,
	}

	for queueName, handler := range queues {
		if queueName != "" { // Skip empty queue names
			c.wg.Add(1) // Track goroutine
			go func(qName string, h types.ConsumerHandler) {
				defer c.wg.Done() // Signal completion
				c.consumeQueue(ctx, qName, h)
			}(queueName, handler)
		}
	}

	return nil
}

func (c *Consumer) consumeQueue(ctx context.Context, queueName string, handler types.ConsumerHandler) {
	// Return early if queue is nil (for testing)
	if c.queue == nil {
		if c.logger != nil {
			c.logger.Warn("Queue is nil, skipping consume", zap.String("queue", queueName))
		}
		return
	}

	if c.logger != nil {
		c.logger.Info("Starting consumer for queue", zap.String("queue", queueName))
	}

	msgs := c.queue.Consume(queueName, false)

	go func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		for {
			for d := range msgs {
				message := &types.ConsumerMessage{
					QueueName: queueName,
					Body:      d.Body,
				}

				if err := handler(ctx, message); err != nil {
					c.logger.Error("Failed to process message", zap.String("queue", queueName), zap.Error(err))
					continue
				}

				if err := d.Ack(false); err != nil {
					c.logger.Error("Failed to acknowledge message", zap.String("queue", queueName), zap.Error(err))
				}
			}

			c.logger.Info("Connection closed, attempting to reconnect", zap.String("queue", queueName))

			if err := c.queue.Retry(ctx, c.config.Rabbit.URI, time.Second); err != nil {
				c.logger.Error("Failed to reconnect, stopping consumer", zap.String("queue", queueName), zap.Error(err))
				cancel()
				break
			}

			msgs = c.queue.Consume(queueName, false)
			c.logger.Info("Successfully reconnected and resumed consuming", zap.String("queue", queueName))
		}
	}()
}

func (c *Consumer) Stop() {
	if c.logger != nil {
		c.logger.Info("Stopping RabbitMQ consumers")
	}

	// Cancel context to signal goroutines to stop
	if c.cancel != nil {
		c.cancel()
	}

	// Wait for all goroutines to finish (with timeout)
	done := make(chan struct{})
	go func() {
		if c.wg != nil {
			c.wg.Wait()
		}
		close(done)
	}()

	select {
	case <-done:
		if c.logger != nil {
			c.logger.Info("All consumers stopped successfully")
		}
	case <-time.After(30 * time.Second):
		if c.logger != nil {
			c.logger.Warn("Timeout waiting for consumers to stop")
		}
	}
}

// Wait waits for all consumer goroutines to finish (useful for testing)
func (c *Consumer) Wait() {
	if c.wg != nil {
		c.wg.Wait()
	}
}
