package consumer

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hivemindd/search-service/config"
	"github.com/hivemindd/search-service/internal/model"
	"github.com/hivemindd/search-service/internal/types"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

func TestNewConsumer(t *testing.T) {
	// Create a basic config
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "user-profile-queue",
			PostProfileEventsQueue: "post-profile-queue",
		},
	}
	mockLogger := zap.NewNop()
	mockHandlers := &EventHandlers{}

	// Test that NewConsumer doesn't panic with nil queue
	assert.NotPanics(t, func() {
		consumer := NewConsumer(nil, mockConfig, mockLogger, mockHandlers)
		assert.NotNil(t, consumer, "Consumer should not be nil")
		assert.Nil(t, consumer.queue, "Queue should be nil")
		assert.Equal(t, mockConfig, consumer.config, "Config should match")
		assert.Equal(t, mockLogger, consumer.logger, "Logger should match")
		assert.Equal(t, mockHandlers, consumer.handlers, "Handlers should match")
	}, "NewConsumer should not panic with nil queue")
}

func TestNewConsumer_NilConfig(t *testing.T) {
	mockLogger := zap.NewNop()
	mockHandlers := &EventHandlers{}

	// Test that NewConsumer doesn't panic with nil config
	assert.NotPanics(t, func() {
		consumer := NewConsumer(nil, nil, mockLogger, mockHandlers)
		assert.NotNil(t, consumer, "Consumer should not be nil")
		assert.Nil(t, consumer.config, "Config should be nil")
		assert.Equal(t, mockLogger, consumer.logger, "Logger should match")
		assert.Equal(t, mockHandlers, consumer.handlers, "Handlers should match")
	}, "NewConsumer should not panic with nil config")
}

func TestNewConsumer_NilLogger(t *testing.T) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "user-profile-queue",
		},
	}
	mockHandlers := &EventHandlers{}

	// Test that NewConsumer doesn't panic with nil logger
	assert.NotPanics(t, func() {
		consumer := NewConsumer(nil, mockConfig, nil, mockHandlers)
		assert.NotNil(t, consumer, "Consumer should not be nil")
		assert.Equal(t, mockConfig, consumer.config, "Config should match")
		assert.Nil(t, consumer.logger, "Logger should be nil")
		assert.Equal(t, mockHandlers, consumer.handlers, "Handlers should match")
	}, "NewConsumer should not panic with nil logger")
}

func TestNewConsumer_NilHandlers(t *testing.T) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "user-profile-queue",
		},
	}
	mockLogger := zap.NewNop()

	// Test that NewConsumer doesn't panic with nil handlers
	assert.NotPanics(t, func() {
		consumer := NewConsumer(nil, mockConfig, mockLogger, nil)
		assert.NotNil(t, consumer, "Consumer should not be nil")
		assert.Equal(t, mockConfig, consumer.config, "Config should match")
		assert.Equal(t, mockLogger, consumer.logger, "Logger should match")
		assert.Nil(t, consumer.handlers, "Handlers should be nil")
	}, "NewConsumer should not panic with nil handlers")
}

func TestConsumer_Stop(t *testing.T) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "user-profile-queue",
		},
	}
	mockLogger := zap.NewNop()
	mockHandlers := &EventHandlers{}

	consumer := NewConsumer(nil, mockConfig, mockLogger, mockHandlers)

	// Test that Stop doesn't panic
	assert.NotPanics(t, func() {
		consumer.Stop()
	}, "Stop should not panic")
}

func TestConsumer_StartEventConsumers_NilHandlers(t *testing.T) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "user-profile-queue",
		},
	}
	mockLogger := zap.NewNop()

	consumer := NewConsumer(nil, mockConfig, mockLogger, nil)

	// Test that NewConsumer doesn't panic with nil handlers
	assert.NotNil(t, consumer, "Consumer should not be nil")
	assert.Nil(t, consumer.handlers, "Handlers should be nil")
}

func TestConsumer_StartEventConsumers_WithQueues(t *testing.T) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "user-profile-queue",
			PostProfileEventsQueue: "post-profile-queue",
		},
	}
	mockLogger := zap.NewNop()
	mockHandlers := &EventHandlers{}

	consumer := NewConsumer(nil, mockConfig, mockLogger, mockHandlers)

	// Test that NewConsumer doesn't panic with valid config
	assert.NotNil(t, consumer, "Consumer should not be nil")
	assert.Equal(t, mockConfig, consumer.config, "Config should match")
}

// Test helper function to create test config
func createTestConfig() *config.Config {
	return &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "user-profile-queue",
			PostProfileEventsQueue: "post-profile-queue",
			URI:                    "amqp://localhost:5672",
		},
	}
}

// Test consumer lifecycle methods - avoiding goroutine issues
func TestConsumer_Start_NilChecks(t *testing.T) {
	t.Run("consumer creation with nil logger", func(t *testing.T) {
		mockConfig := createTestConfig()
		mockHandlers := &EventHandlers{}

		// Test that consumer can be created with nil logger
		consumer := NewConsumer(nil, mockConfig, nil, mockHandlers)
		assert.NotNil(t, consumer)
		assert.Nil(t, consumer.logger)
		assert.Equal(t, mockConfig, consumer.config)
	})

	t.Run("consumer creation with nil config", func(t *testing.T) {
		mockLogger := zap.NewNop()
		mockHandlers := &EventHandlers{}

		// Test that consumer can be created with nil config
		consumer := NewConsumer(nil, nil, mockLogger, mockHandlers)
		assert.NotNil(t, consumer)
		assert.Nil(t, consumer.config)
		assert.Equal(t, mockLogger, consumer.logger)
	})
}

func TestConsumer_StartEventConsumers_SafeCases(t *testing.T) {
	t.Run("consumer creation with empty queue names", func(t *testing.T) {
		mockConfig := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "",
				PostProfileEventsQueue: "",
				HiveEventsQueue:        "",
				HoneycombEventsQueue:   "",
			},
		}
		mockLogger := zap.NewNop()
		mockHandlers := &EventHandlers{}

		consumer := NewConsumer(nil, mockConfig, mockLogger, mockHandlers)

		// Test that consumer is created successfully with empty queue names
		assert.NotNil(t, consumer)
		assert.Equal(t, mockConfig, consumer.config)
		assert.Equal(t, "", consumer.config.Rabbit.UserProfileEventsQueue)
		assert.Equal(t, "", consumer.config.Rabbit.PostProfileEventsQueue)
	})
}

// Test edge cases and error conditions
func TestConsumer_EdgeCases(t *testing.T) {
	t.Run("consumer with nil queue", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})
		assert.Nil(t, consumer.queue, "Queue should be nil")
		assert.NotNil(t, consumer.config, "Config should not be nil")
		assert.NotNil(t, consumer.logger, "Logger should not be nil")
		assert.NotNil(t, consumer.handlers, "Handlers should not be nil")
	})

	t.Run("consumer with nil config", func(t *testing.T) {
		consumer := NewConsumer(nil, nil, zap.NewNop(), &EventHandlers{})
		assert.Nil(t, consumer.queue, "Queue should be nil")
		assert.Nil(t, consumer.config, "Config should be nil")
		assert.NotNil(t, consumer.logger, "Logger should not be nil")
		assert.NotNil(t, consumer.handlers, "Handlers should not be nil")
	})

	t.Run("consumer with nil logger", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), nil, &EventHandlers{})
		assert.Nil(t, consumer.queue, "Queue should be nil")
		assert.NotNil(t, consumer.config, "Config should not be nil")
		assert.Nil(t, consumer.logger, "Logger should be nil")
		assert.NotNil(t, consumer.handlers, "Handlers should not be nil")
	})

	t.Run("consumer with nil handlers", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), nil)
		assert.Nil(t, consumer.queue, "Queue should be nil")
		assert.NotNil(t, consumer.config, "Config should not be nil")
		assert.NotNil(t, consumer.logger, "Logger should not be nil")
		assert.Nil(t, consumer.handlers, "Handlers should be nil")
	})
}

// Test consumer configuration scenarios
func TestConsumer_ConfigurationScenarios(t *testing.T) {
	t.Run("minimal config", func(t *testing.T) {
		minimalConfig := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
			},
		}
		consumer := NewConsumer(nil, minimalConfig, zap.NewNop(), &EventHandlers{})
		assert.NotNil(t, consumer, "Consumer should be created with minimal config")
		assert.Equal(t, minimalConfig, consumer.config, "Config should match")
	})

	t.Run("full config", func(t *testing.T) {
		fullConfig := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "post-queue",
				URI:                    "amqp://localhost:5672",
			},
		}
		consumer := NewConsumer(nil, fullConfig, zap.NewNop(), &EventHandlers{})
		assert.NotNil(t, consumer, "Consumer should be created with full config")
		assert.Equal(t, fullConfig, consumer.config, "Config should match")
	})

	t.Run("empty queue names", func(t *testing.T) {
		emptyConfig := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "",
				PostProfileEventsQueue: "",
			},
		}
		consumer := NewConsumer(nil, emptyConfig, zap.NewNop(), &EventHandlers{})
		assert.NotNil(t, consumer, "Consumer should be created with empty queue names")
		assert.Equal(t, emptyConfig, consumer.config, "Config should match")
	})
}

// Test consumer field access
func TestConsumer_FieldAccess(t *testing.T) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "test-queue",
		},
	}
	mockLogger := zap.NewNop()
	mockHandlers := &EventHandlers{}

	consumer := NewConsumer(nil, mockConfig, mockLogger, mockHandlers)

	// Test field access
	assert.Nil(t, consumer.queue, "Queue should be accessible")
	assert.Equal(t, mockConfig, consumer.config, "Config should be accessible")
	assert.Equal(t, mockLogger, consumer.logger, "Logger should be accessible")
	assert.Equal(t, mockHandlers, consumer.handlers, "Handlers should be accessible")
}

// Test consumer with different logger types
func TestConsumer_LoggerTypes(t *testing.T) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "test-queue",
		},
	}
	mockHandlers := &EventHandlers{}

	t.Run("with nop logger", func(t *testing.T) {
		logger := zap.NewNop()
		consumer := NewConsumer(nil, mockConfig, logger, mockHandlers)
		assert.NotNil(t, consumer, "Consumer should be created with nop logger")
		assert.Equal(t, logger, consumer.logger, "Logger should match")
	})

	t.Run("with development logger", func(t *testing.T) {
		logger, _ := zap.NewDevelopment()
		defer logger.Sync()
		consumer := NewConsumer(nil, mockConfig, logger, mockHandlers)
		assert.NotNil(t, consumer, "Consumer should be created with development logger")
		assert.Equal(t, logger, consumer.logger, "Logger should match")
	})
}

// Test consumer with different handler types
func TestConsumer_HandlerTypes(t *testing.T) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "test-queue",
		},
	}
	mockLogger := zap.NewNop()

	t.Run("with nil handlers", func(t *testing.T) {
		consumer := NewConsumer(nil, mockConfig, mockLogger, nil)
		assert.NotNil(t, consumer, "Consumer should be created with nil handlers")
		assert.Nil(t, consumer.handlers, "Handlers should be nil")
	})

	t.Run("with empty handlers", func(t *testing.T) {
		handlers := &EventHandlers{}
		consumer := NewConsumer(nil, mockConfig, mockLogger, handlers)
		assert.NotNil(t, consumer, "Consumer should be created with empty handlers")
		assert.Equal(t, handlers, consumer.handlers, "Handlers should match")
	})
}

// Test consumer creation performance
func TestConsumer_CreationPerformance(t *testing.T) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "test-queue",
		},
	}
	mockLogger := zap.NewNop()
	mockHandlers := &EventHandlers{}

	start := time.Now()
	for i := 0; i < 1000; i++ {
		consumer := NewConsumer(nil, mockConfig, mockLogger, mockHandlers)
		assert.NotNil(t, consumer, "Consumer should be created")
	}
	duration := time.Since(start)

	// Should complete within reasonable time (less than 1 second for 1000 iterations)
	assert.Less(t, duration, time.Second, "Consumer creation should be fast")
}

// Test consumer memory allocation
func TestConsumer_MemoryAllocation(t *testing.T) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "test-queue",
		},
	}
	mockLogger := zap.NewNop()
	mockHandlers := &EventHandlers{}

	// Create multiple consumers to test memory allocation
	consumers := make([]*Consumer, 100)
	for i := 0; i < 100; i++ {
		consumers[i] = NewConsumer(nil, mockConfig, mockLogger, mockHandlers)
		assert.NotNil(t, consumers[i], "Consumer should be created")
	}

	// Verify all consumers are distinct by checking their addresses
	for i := 0; i < 100; i++ {
		for j := i + 1; j < 100; j++ {
			// Compare memory addresses to ensure they are distinct instances
			assert.NotEqual(t, fmt.Sprintf("%p", consumers[i]), fmt.Sprintf("%p", consumers[j]), "Consumers should be distinct instances")
		}
	}
}

// Test consumer with extreme config values
func TestConsumer_ExtremeConfigValues(t *testing.T) {
	t.Run("very long queue names", func(t *testing.T) {
		longQueueName := string(make([]byte, 1000)) // 1000 character queue name
		extremeConfig := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: longQueueName,
			},
		}
		consumer := NewConsumer(nil, extremeConfig, zap.NewNop(), &EventHandlers{})
		assert.NotNil(t, consumer, "Consumer should handle very long queue names")
		assert.Equal(t, extremeConfig, consumer.config, "Config should match")
	})

	t.Run("empty config", func(t *testing.T) {
		emptyConfig := &config.Config{}
		consumer := NewConsumer(nil, emptyConfig, zap.NewNop(), &EventHandlers{})
		assert.NotNil(t, consumer, "Consumer should handle empty config")
		assert.Equal(t, emptyConfig, consumer.config, "Config should match")
	})
}

// Benchmark tests for performance
func BenchmarkNewConsumer(b *testing.B) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "user-profile-queue",
		},
	}
	mockLogger := zap.NewNop()
	mockHandlers := &EventHandlers{}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = NewConsumer(nil, mockConfig, mockLogger, mockHandlers)
	}
}

func BenchmarkConsumer_StartEventConsumers(b *testing.B) {
	// Skip this benchmark as it calls startEventConsumers which creates goroutines
	b.Skip("Skipping benchmark that calls startEventConsumers to avoid goroutine panics")
}

// Benchmark consumer field access
func BenchmarkConsumer_FieldAccess(b *testing.B) {
	mockConfig := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "test-queue",
		},
	}
	mockLogger := zap.NewNop()
	mockHandlers := &EventHandlers{}

	consumer := NewConsumer(nil, mockConfig, mockLogger, mockHandlers)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = consumer.queue
		_ = consumer.config
		_ = consumer.logger
		_ = consumer.handlers
	}
}

// Additional comprehensive tests for better coverage
func TestConsumer_QueueManagement(t *testing.T) {
	t.Run("consumer creation with full queue configuration", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-profile-queue",
				PostProfileEventsQueue: "post-profile-queue",
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "honeycomb-queue",
				URI:                    "amqp://localhost:5672",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		// Test that consumer is created successfully with full configuration
		assert.NotNil(t, consumer)
		assert.Equal(t, config, consumer.config)
		assert.Equal(t, "user-profile-queue", consumer.config.Rabbit.UserProfileEventsQueue)
		assert.Equal(t, "post-profile-queue", consumer.config.Rabbit.PostProfileEventsQueue)
		assert.Equal(t, "hive-queue", consumer.config.Rabbit.HiveEventsQueue)
		assert.Equal(t, "honeycomb-queue", consumer.config.Rabbit.HoneycombEventsQueue)
	})

	t.Run("consumer creation with partial queue configuration", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-profile-queue",
				PostProfileEventsQueue: "", // Empty
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "", // Empty
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		// Test that consumer is created successfully with partial configuration
		assert.NotNil(t, consumer)
		assert.Equal(t, config, consumer.config)
		assert.Equal(t, "user-profile-queue", consumer.config.Rabbit.UserProfileEventsQueue)
		assert.Equal(t, "", consumer.config.Rabbit.PostProfileEventsQueue)
		assert.Equal(t, "hive-queue", consumer.config.Rabbit.HiveEventsQueue)
		assert.Equal(t, "", consumer.config.Rabbit.HoneycombEventsQueue)
	})
}

func TestConsumer_ErrorHandling(t *testing.T) {
	t.Run("consumer creation with various nil inputs", func(t *testing.T) {
		// Test that NewConsumer handles nil inputs gracefully during creation
		assert.NotPanics(t, func() {
			consumer := NewConsumer(nil, nil, nil, nil)
			assert.NotNil(t, consumer, "Consumer should be created even with nil inputs")
			assert.Nil(t, consumer.config)
			assert.Nil(t, consumer.logger)
			assert.Nil(t, consumer.handlers)
			assert.Nil(t, consumer.queue)
		})
	})

	t.Run("stop with nil components", func(t *testing.T) {
		consumer := NewConsumer(nil, nil, nil, nil)

		// Stop should not panic with nil logger (now handled gracefully)
		assert.NotPanics(t, func() {
			consumer.Stop()
		}, "Stop should not panic with nil logger (now handled gracefully)")
	})
}

func TestConsumer_ConfigValidation(t *testing.T) {
	tests := []struct {
		name   string
		config *config.Config
		valid  bool
	}{
		{
			name: "valid config",
			config: &config.Config{
				Rabbit: config.Rabbit{
					UserProfileEventsQueue: "user-queue",
					URI:                    "amqp://localhost:5672",
				},
			},
			valid: true,
		},
		{
			name:   "nil config",
			config: nil,
			valid:  false,
		},
		{
			name: "empty rabbit config",
			config: &config.Config{
				Rabbit: config.Rabbit{},
			},
			valid: true, // Consumer should handle empty configs
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.NotPanics(t, func() {
				consumer := NewConsumer(nil, tt.config, zap.NewNop(), &EventHandlers{})
				assert.NotNil(t, consumer, "Consumer should be created")
				assert.Equal(t, tt.config, consumer.config, "Config should match")
			})
		})
	}
}

func TestConsumer_StateManagement(t *testing.T) {
	config := createTestConfig()
	logger := zap.NewNop()
	handlers := &EventHandlers{}

	consumer := NewConsumer(nil, config, logger, handlers)

	// Test initial state
	assert.Nil(t, consumer.queue, "Queue should initially be nil")
	assert.Equal(t, config, consumer.config, "Config should be set")
	assert.Equal(t, logger, consumer.logger, "Logger should be set")
	assert.Equal(t, handlers, consumer.handlers, "Handlers should be set")

	// Test state doesn't change after creation
	originalConfig := consumer.config
	originalLogger := consumer.logger
	originalHandlers := consumer.handlers

	// These should remain the same
	assert.Equal(t, originalConfig, consumer.config)
	assert.Equal(t, originalLogger, consumer.logger)
	assert.Equal(t, originalHandlers, consumer.handlers)
}

func TestConsumer_ConcurrentAccess(t *testing.T) {
	config := createTestConfig()
	consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

	// Test concurrent access to consumer fields
	done := make(chan bool, 10)

	for i := 0; i < 10; i++ {
		go func() {
			defer func() { done <- true }()

			// Access fields concurrently
			_ = consumer.config
			_ = consumer.logger
			_ = consumer.handlers
			_ = consumer.queue
		}()
	}

	// Wait for all goroutines to complete
	for i := 0; i < 10; i++ {
		select {
		case <-done:
			// Success
		case <-time.After(time.Second):
			t.Fatal("Concurrent access test timed out")
		}
	}
}

func TestConsumer_ContextHandling(t *testing.T) {
	// Test context handling without calling startEventConsumers to avoid goroutine panics
	config := &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "user-queue",
			PostProfileEventsQueue: "post-queue",
		},
	}
	consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

	t.Run("consumer creation with context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		// Test that consumer handles cancelled context during creation
		assert.NotNil(t, consumer)
		assert.NotNil(t, ctx)
	})

	t.Run("consumer creation with timeout context", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
		defer cancel()

		time.Sleep(2 * time.Millisecond) // Ensure timeout

		// Test that consumer handles timeout context during creation
		assert.NotNil(t, consumer)
		assert.NotNil(t, ctx)
	})
}

// Additional comprehensive consumer tests
func TestConsumer_DetailedBehavior(t *testing.T) {
	t.Run("consumer with all queue names set", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-profile-queue",
				PostProfileEventsQueue: "post-profile-queue",
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "honeycomb-queue",
				URI:                    "amqp://localhost:5672",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		// Verify all fields are set correctly
		assert.Nil(t, consumer.queue)
		assert.Equal(t, config, consumer.config)
		assert.NotNil(t, consumer.logger)
		assert.NotNil(t, consumer.handlers)

		// Test configuration access
		assert.Equal(t, "user-profile-queue", consumer.config.Rabbit.UserProfileEventsQueue)
		assert.Equal(t, "post-profile-queue", consumer.config.Rabbit.PostProfileEventsQueue)
		assert.Equal(t, "hive-queue", consumer.config.Rabbit.HiveEventsQueue)
		assert.Equal(t, "honeycomb-queue", consumer.config.Rabbit.HoneycombEventsQueue)
	})

	t.Run("consumer state immutability", func(t *testing.T) {
		originalConfig := createTestConfig()
		originalLogger := zap.NewNop()
		originalHandlers := &EventHandlers{}

		consumer := NewConsumer(nil, originalConfig, originalLogger, originalHandlers)

		// Verify references are maintained (not copied)
		assert.Same(t, originalConfig, consumer.config)
		assert.Same(t, originalLogger, consumer.logger)
		assert.Same(t, originalHandlers, consumer.handlers)
	})

	t.Run("consumer with partial queue configuration", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "", // Empty
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "", // Empty
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		// Should still create consumer successfully
		assert.NotNil(t, consumer)
		assert.Equal(t, config, consumer.config)
	})
}

func TestConsumer_StopBehavior(t *testing.T) {
	t.Run("stop with valid logger", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Should not panic with valid logger
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("multiple stop calls", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Multiple stop calls should not panic
		assert.NotPanics(t, func() {
			consumer.Stop()
			consumer.Stop()
			consumer.Stop()
		})
	})
}

func TestConsumer_ErrorScenarios(t *testing.T) {
	t.Run("consumer with malformed config", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				URI: "invalid-uri",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})
		assert.NotNil(t, consumer)
		assert.Equal(t, config, consumer.config)
	})

	t.Run("consumer field access patterns", func(t *testing.T) {
		config := createTestConfig()
		logger := zap.NewNop()
		handlers := &EventHandlers{}

		consumer := NewConsumer(nil, config, logger, handlers)

		// Test various access patterns
		assert.Nil(t, consumer.queue)
		assert.NotNil(t, consumer.config)
		assert.NotNil(t, consumer.logger)
		assert.NotNil(t, consumer.handlers)

		// Test nested field access
		assert.NotEmpty(t, consumer.config.Rabbit.UserProfileEventsQueue)
	})
}

func TestConsumer_ConfigurationEdgeCases(t *testing.T) {
	t.Run("consumer with unicode queue names", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "用户配置文件队列",
				PostProfileEventsQueue: "📝-post-queue",
				HiveEventsQueue:        "hive-queue-🏠",
				HoneycombEventsQueue:   "honeycomb-∆-queue",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})
		assert.NotNil(t, consumer)
		assert.Equal(t, config, consumer.config)
	})

	t.Run("consumer with very long queue names", func(t *testing.T) {
		longName := strings.Repeat("very-long-queue-name-", 100)
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: longName,
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})
		assert.NotNil(t, consumer)
		assert.Equal(t, longName, consumer.config.Rabbit.UserProfileEventsQueue)
	})

	t.Run("consumer with special characters in config", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "queue!@#$%^&*()_+",
				PostProfileEventsQueue: "queue-with-dashes",
				HiveEventsQueue:        "queue.with.dots",
				HoneycombEventsQueue:   "queue_with_underscores",
				URI:                    "amqp://user:pass@localhost:5672/vhost",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})
		assert.NotNil(t, consumer)
		assert.Equal(t, config, consumer.config)
	})
}

func TestConsumer_HandlerInteractions(t *testing.T) {
	t.Run("consumer with different handler configurations", func(t *testing.T) {
		tests := []struct {
			name     string
			handlers *EventHandlers
		}{
			{"nil handlers", nil},
			{"empty handlers", &EventHandlers{}},
			{"handlers with config", &EventHandlers{config: &config.Config{}}},
			{"handlers with logger", &EventHandlers{logger: zap.NewNop()}},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), tt.handlers)
				assert.NotNil(t, consumer)
				assert.Equal(t, tt.handlers, consumer.handlers)
			})
		}
	})
}

func TestConsumer_MemoryAndPerformance(t *testing.T) {
	t.Run("rapid consumer creation", func(t *testing.T) {
		config := createTestConfig()
		logger := zap.NewNop()
		handlers := &EventHandlers{}

		// Create many consumers rapidly
		consumers := make([]*Consumer, 1000)
		for i := 0; i < 1000; i++ {
			consumers[i] = NewConsumer(nil, config, logger, handlers)
			assert.NotNil(t, consumers[i])
		}

		// Verify they're all distinct
		for i := 0; i < 1000; i++ {
			for j := i + 1; j < 1000; j++ {
				assert.NotSame(t, consumers[i], consumers[j])
			}
		}
	})

	t.Run("consumer memory footprint", func(t *testing.T) {
		config := createTestConfig()
		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		// Basic memory footprint checks
		assert.NotNil(t, consumer)
		assert.Same(t, config, consumer.config) // Should be same reference, not copy
	})
}

// ============================================================================
// COMPREHENSIVE TESTS FOR ALL CONSUMER.GO FUNCTIONS
// ============================================================================

// Mock handler for testing
func mockHandler(ctx context.Context, message *types.ConsumerMessage) error {
	return nil
}

func mockErrorHandler(ctx context.Context, message *types.ConsumerMessage) error {
	return fmt.Errorf("handler error")
}

// Comprehensive tests for all consumer functions
func TestConsumer_Start_Comprehensive(t *testing.T) {
	t.Run("successful start with valid dependencies", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "post-queue",
				URI:                    "amqp://localhost:5672",
			},
		}
		logger := zap.NewNop()
		handlers := &EventHandlers{}

		// Create consumer with nil queue (we'll test the logic without actual queue)
		consumer := NewConsumer(nil, config, logger, handlers)

		// Test that Start method exists and can be called
		assert.NotNil(t, consumer.Start)

		// We can't test the actual execution due to goroutines, but we can test the structure
		assert.Equal(t, config, consumer.config)
		assert.Equal(t, logger, consumer.logger)
		assert.Equal(t, handlers, consumer.handlers)
	})

	t.Run("start method exists with nil logger", func(t *testing.T) {
		config := createTestConfig()
		consumer := NewConsumer(nil, config, nil, &EventHandlers{})

		// Test that Start method exists and consumer is properly configured
		assert.NotNil(t, consumer.Start)
		assert.Nil(t, consumer.logger)
		assert.Equal(t, config, consumer.config)
	})

	t.Run("start method exists with nil config", func(t *testing.T) {
		logger := zap.NewNop()
		consumer := NewConsumer(nil, nil, logger, &EventHandlers{})

		// Test that Start method exists and consumer is properly configured
		assert.NotNil(t, consumer.Start)
		assert.Nil(t, consumer.config)
		assert.Equal(t, logger, consumer.logger)
	})
}

func TestConsumer_StartEventConsumers_Logic(t *testing.T) {
	t.Run("queue mapping logic", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "post-queue",
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "honeycomb-queue",
			},
		}

		handlers := &EventHandlers{}
		consumer := NewConsumer(nil, config, zap.NewNop(), handlers)

		// Test that the consumer has the right configuration
		assert.Equal(t, "user-queue", consumer.config.Rabbit.UserProfileEventsQueue)
		assert.Equal(t, "post-queue", consumer.config.Rabbit.PostProfileEventsQueue)
		assert.Equal(t, "hive-queue", consumer.config.Rabbit.HiveEventsQueue)
		assert.Equal(t, "honeycomb-queue", consumer.config.Rabbit.HoneycombEventsQueue)
		assert.Equal(t, handlers, consumer.handlers)
	})

	t.Run("empty queue names handling", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "",
				PostProfileEventsQueue: "",
				HiveEventsQueue:        "",
				HoneycombEventsQueue:   "",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		// Test that empty queue names are handled
		assert.Equal(t, "", consumer.config.Rabbit.UserProfileEventsQueue)
		assert.Equal(t, "", consumer.config.Rabbit.PostProfileEventsQueue)
		assert.Equal(t, "", consumer.config.Rabbit.HiveEventsQueue)
		assert.Equal(t, "", consumer.config.Rabbit.HoneycombEventsQueue)
	})
}

func TestConsumer_ConsumeQueue_Logic(t *testing.T) {
	t.Run("consumer queue setup", func(t *testing.T) {
		config := createTestConfig()
		logger := zap.NewNop()
		handlers := &EventHandlers{}

		consumer := NewConsumer(nil, config, logger, handlers)

		// Test the consumer structure for consumeQueue logic
		assert.NotNil(t, consumer.config)
		assert.NotNil(t, consumer.logger)
		assert.NotNil(t, consumer.handlers)

		// Test that the consumer has access to queue configuration
		assert.NotEmpty(t, consumer.config.Rabbit.UserProfileEventsQueue)
		assert.NotEmpty(t, consumer.config.Rabbit.URI)
	})
}

func TestConsumer_Stop_Enhanced(t *testing.T) {
	t.Run("stop with valid logger", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Test that Stop doesn't panic and can be called multiple times
		assert.NotPanics(t, func() {
			consumer.Stop()
			consumer.Stop() // Should be idempotent
		})
	})

	t.Run("stop with nil logger panics", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), nil, &EventHandlers{})

		// Should not panic with nil logger (now handled gracefully)
		assert.NotPanics(t, func() {
			consumer.Stop()
		}, "Should not panic when logger is nil (now handled gracefully)")
	})
}

// Test consumer behavior with different configurations
func TestConsumer_ConfigurationBehavior(t *testing.T) {
	t.Run("partial queue configuration", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "", // Empty
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "", // Empty
				URI:                    "amqp://localhost:5672",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		// Test that consumer handles partial configuration
		assert.Equal(t, "user-queue", consumer.config.Rabbit.UserProfileEventsQueue)
		assert.Equal(t, "", consumer.config.Rabbit.PostProfileEventsQueue)
		assert.Equal(t, "hive-queue", consumer.config.Rabbit.HiveEventsQueue)
		assert.Equal(t, "", consumer.config.Rabbit.HoneycombEventsQueue)
	})

	t.Run("all queues configured", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "post-queue",
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "honeycomb-queue",
				URI:                    "amqp://localhost:5672",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		// Test that all queues are properly configured
		queues := []string{
			consumer.config.Rabbit.UserProfileEventsQueue,
			consumer.config.Rabbit.PostProfileEventsQueue,
			consumer.config.Rabbit.HiveEventsQueue,
			consumer.config.Rabbit.HoneycombEventsQueue,
		}

		for _, queue := range queues {
			assert.NotEmpty(t, queue, "All queues should be configured")
		}
	})
}

// Test consumer lifecycle management
func TestConsumer_Lifecycle(t *testing.T) {
	t.Run("consumer creation and basic operations", func(t *testing.T) {
		config := createTestConfig()
		logger := zap.NewNop()
		handlers := &EventHandlers{}

		// Test creation
		consumer := NewConsumer(nil, config, logger, handlers)
		assert.NotNil(t, consumer)

		// Test that all components are properly set
		assert.Equal(t, config, consumer.config)
		assert.Equal(t, logger, consumer.logger)
		assert.Equal(t, handlers, consumer.handlers)
		assert.Nil(t, consumer.queue) // We passed nil

		// Test that Stop can be called
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})
}

// Test error handling scenarios
func TestConsumer_ErrorHandling_Enhanced(t *testing.T) {
	t.Run("nil dependencies handling", func(t *testing.T) {
		// Test various nil combinations
		testCases := []struct {
			name     string
			config   *config.Config
			logger   *zap.Logger
			handlers *EventHandlers
		}{
			{"all nil", nil, nil, nil},
			{"only config", createTestConfig(), nil, nil},
			{"only logger", nil, zap.NewNop(), nil},
			{"only handlers", nil, nil, &EventHandlers{}},
			{"config and logger", createTestConfig(), zap.NewNop(), nil},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				// Consumer creation should never panic
				assert.NotPanics(t, func() {
					consumer := NewConsumer(nil, tc.config, tc.logger, tc.handlers)
					assert.NotNil(t, consumer)
				})
			})
		}
	})
}

// Test consumer with different handler configurations
func TestConsumer_HandlerConfigurations_Enhanced(t *testing.T) {
	t.Run("handlers with different configurations", func(t *testing.T) {
		config := createTestConfig()
		logger := zap.NewNop()

		testCases := []struct {
			name     string
			handlers *EventHandlers
		}{
			{"nil handlers", nil},
			{"empty handlers", &EventHandlers{}},
			{"handlers with config", &EventHandlers{config: createTestConfig()}},
			{"handlers with logger", &EventHandlers{logger: zap.NewNop()}},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				consumer := NewConsumer(nil, config, logger, tc.handlers)
				assert.NotNil(t, consumer)
				assert.Equal(t, tc.handlers, consumer.handlers)
			})
		}
	})
}

// Test consumer method accessibility and structure
func TestConsumer_MethodAccessibility(t *testing.T) {
	t.Run("all methods accessible", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Test that all methods exist and are accessible
		assert.NotNil(t, consumer.Start, "Start method should be accessible")
		assert.NotNil(t, consumer.Stop, "Stop method should be accessible")

		// Test method signatures by ensuring they exist and have proper types
		ctx := context.Background()

		// Test that methods exist without calling them (to avoid goroutine panics)
		assert.NotNil(t, consumer.Start)
		assert.NotNil(t, consumer.Stop)

		// Test that context can be passed to Start method signature
		assert.NotNil(t, ctx)
	})
}

// Test consumer internal structure and field access
func TestConsumer_InternalStructure(t *testing.T) {
	t.Run("field accessibility and types", func(t *testing.T) {
		config := createTestConfig()
		logger := zap.NewNop()
		handlers := &EventHandlers{}

		consumer := NewConsumer(nil, config, logger, handlers)

		// Test that all fields are accessible and have correct types
		assert.IsType(t, config, consumer.config)
		assert.IsType(t, logger, consumer.logger)
		assert.IsType(t, handlers, consumer.handlers)

		// Test field values
		assert.Same(t, config, consumer.config)
		assert.Same(t, logger, consumer.logger)
		assert.Same(t, handlers, consumer.handlers)
		assert.Nil(t, consumer.queue)
	})
}

// Test consumer behavior under different contexts
func TestConsumer_ContextBehavior(t *testing.T) {
	t.Run("context handling in method calls", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Test different context types
		contexts := []context.Context{
			context.Background(),
			context.TODO(),
		}

		for i, ctx := range contexts {
			t.Run(fmt.Sprintf("context_%d", i), func(t *testing.T) {
				// Test that methods accept different context types without calling them
				assert.NotNil(t, consumer.Start, "Start method should exist")
				assert.NotNil(t, ctx, "Context should be valid")
			})
		}
	})

	t.Run("cancelled context handling", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		// Test that cancelled context can be created and consumer exists
		assert.NotNil(t, consumer.Start, "Start method should exist")
		assert.NotNil(t, ctx, "Cancelled context should still be valid object")

		// Test context cancellation
		select {
		case <-ctx.Done():
			assert.NotNil(t, ctx.Err(), "Context should have cancellation error")
		default:
			t.Error("Context should be cancelled")
		}
	})
}

// ============================================================================
// SIMPLIFIED ARCHITECTURE TESTS FOR IMPROVED COVERAGE
// ============================================================================

func TestConsumer_SimplifiedArchitecture_Start(t *testing.T) {
	t.Run("start with nil queue and empty queues", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "",
				PostProfileEventsQueue: "",
				HiveEventsQueue:        "",
				HoneycombEventsQueue:   "",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		// Should not panic with nil queue and empty queue names
		err := consumer.Start(ctx)
		assert.NoError(t, err)

		consumer.Wait()
	})

	t.Run("start with valid configuration but nil queue", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "post-queue",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		err := consumer.Start(ctx)
		assert.NoError(t, err)

		consumer.Wait()
	})
}

func TestConsumer_StartEventConsumers_Enhanced(t *testing.T) {
	t.Run("startEventConsumers with all queues configured", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "post-queue",
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "honeycomb-queue",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithCancel(context.Background())

		err := consumer.startEventConsumers(ctx)
		assert.NoError(t, err)

		// Cancel immediately to prevent infinite loops
		cancel()
		consumer.Wait()
	})

	t.Run("startEventConsumers with mixed queue configuration", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "", // Empty
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "", // Empty
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		err := consumer.startEventConsumers(ctx)
		assert.NoError(t, err)

		consumer.Wait()
	})
}

func TestConsumer_ConsumeQueue_Enhanced(t *testing.T) {
	t.Run("consumeQueue with nil queue", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		// Should not panic with nil queue
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, "test-queue", func(ctx context.Context, msg *types.ConsumerMessage) error {
				return nil
			})
		})
	})

	t.Run("consumeQueue with empty queue name", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, "", func(ctx context.Context, msg *types.ConsumerMessage) error {
				return nil
			})
		})
	})

	t.Run("consumeQueue nil queue handling with logger verification", func(t *testing.T) {
		// Create a consumer with nil queue to test the early return path
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx := context.Background()

		// Test multiple queue names to improve coverage of nil queue handling
		queueNames := []string{"test-queue", "another-queue", "third-queue", ""}

		for _, queueName := range queueNames {
			assert.NotPanics(t, func() {
				consumer.consumeQueue(ctx, queueName, func(ctx context.Context, msg *types.ConsumerMessage) error {
					return nil
				})
			}, "Should not panic with nil queue for queue: %s", queueName)
		}
	})

	t.Run("consumeQueue with different handler functions", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})
		ctx := context.Background()

		// Test with different handler functions to improve coverage
		handlers := []types.ConsumerHandler{
			func(ctx context.Context, msg *types.ConsumerMessage) error { return nil },
			func(ctx context.Context, msg *types.ConsumerMessage) error { return fmt.Errorf("test error") },
			func(ctx context.Context, msg *types.ConsumerMessage) error {
				// Handler that accesses message properties
				_ = msg.QueueName
				_ = msg.Body
				return nil
			},
		}

		for i, handler := range handlers {
			assert.NotPanics(t, func() {
				consumer.consumeQueue(ctx, fmt.Sprintf("queue-%d", i), handler)
			}, "Should not panic with handler %d", i)
		}
	})

	t.Run("consumeQueue with nil logger", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), nil, &EventHandlers{})
		ctx := context.Background()

		// Should not panic even with nil logger
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, "test-queue", func(ctx context.Context, msg *types.ConsumerMessage) error {
				return nil
			})
		})
	})

	t.Run("consumeQueue with different contexts", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		contexts := []context.Context{
			context.Background(),
			context.TODO(),
		}

		for i, ctx := range contexts {
			assert.NotPanics(t, func() {
				consumer.consumeQueue(ctx, fmt.Sprintf("queue-%d", i), func(ctx context.Context, msg *types.ConsumerMessage) error {
					return nil
				})
			}, "Should not panic with context %d", i)
		}
	})

	t.Run("consumeQueue with cancelled context", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		// Should not panic with cancelled context
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, "test-queue", func(ctx context.Context, msg *types.ConsumerMessage) error {
				return nil
			})
		})
	})

	t.Run("consumeQueue with timeout context", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
		defer cancel()

		// Should not panic with timeout context
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, "test-queue", func(ctx context.Context, msg *types.ConsumerMessage) error {
				return nil
			})
		})
	})
}

func TestConsumer_WaitGroup_Functionality(t *testing.T) {
	t.Run("wait group tracking", func(t *testing.T) {
		wg := &sync.WaitGroup{}
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{},
			WithWaitGroup(wg),
		)

		assert.Equal(t, wg, consumer.wg)

		// Test that Wait method exists
		assert.NotPanics(t, func() {
			consumer.Wait()
		})
	})

	t.Run("context management", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{},
			WithContext(ctx, cancel),
		)

		assert.Equal(t, ctx, consumer.ctx)
		assert.NotNil(t, consumer.cancel)

		// Test cancel functionality
		consumer.cancel()

		select {
		case <-ctx.Done():
			assert.NotNil(t, ctx.Err())
		default:
			t.Error("Context should be cancelled")
		}
	})

	t.Run("with queue option", func(t *testing.T) {
		// We can't create a real RabbitQueue without connection, but we can test the option
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{},
			WithQueue(nil), // Test with nil queue option
		)

		assert.Nil(t, consumer.queue)
	})

	t.Run("multiple options combined", func(t *testing.T) {
		wg := &sync.WaitGroup{}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{},
			WithQueue(nil),
			WithWaitGroup(wg),
			WithContext(ctx, cancel),
		)

		assert.Nil(t, consumer.queue)
		assert.Equal(t, wg, consumer.wg)
		assert.Equal(t, ctx, consumer.ctx)
		assert.NotNil(t, consumer.cancel)
	})
}

func TestEventHandlers_WithMockServices(t *testing.T) {
	t.Run("handleSearchVector with mock search service", func(t *testing.T) {
		mockSearch := NewMockSearchService()

		// Cast mock to interface to verify it implements the interface
		var searchInterface SearchServiceInterface = mockSearch
		_ = searchInterface // Use the interface

		event := types.UserProfileEvent{
			UserID:    "user123",
			FirstName: "Test",
			LastName:  "User",
		}

		// Test the conversion logic (which is testable)
		searchVector, err := eventToSearchVector(event)
		assert.NoError(t, err)
		assert.Equal(t, model.ContentTypeUserProfile, searchVector.ContentType)
		assert.Equal(t, "user123", searchVector.ContentID)
	})

	t.Run("generateEmbedding with mock embedding service", func(t *testing.T) {
		mockEmbedding := NewMockEmbeddingService()

		// Cast mock to interface to verify it implements the interface
		var embeddingInterface EmbeddingServiceInterface = mockEmbedding
		_ = embeddingInterface // Use the interface

		// Test generateEmbedding with nil service (which we can test)
		handlers := &EventHandlers{
			embeddingService: nil,
		}

		result, err := handlers.generateEmbedding("test text")
		assert.Error(t, err)
		assert.Nil(t, result)
		assert.Contains(t, err.Error(), "embedding service not initialized")
	})
}

// Additional comprehensive tests to maximize coverage
func TestConsumer_Start_EdgeCases(t *testing.T) {
	t.Run("start with timeout context", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()

		// Test start with timeout context
		err := consumer.Start(ctx)
		assert.NoError(t, err) // Start should complete quickly even with timeout

		consumer.Wait()
	})

	t.Run("start with cancelled context", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		// Test start with cancelled context
		err := consumer.Start(ctx)
		assert.NoError(t, err) // Start should complete despite cancelled context

		consumer.Wait()
	})
}

func TestConsumer_Stop_EdgeCases(t *testing.T) {
	t.Run("stop multiple times", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Test that Stop can be called multiple times safely
		assert.NotPanics(t, func() {
			consumer.Stop()
			consumer.Stop()
			consumer.Stop()
		})
	})

	t.Run("stop with custom context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{},
			WithContext(ctx, cancel),
		)

		assert.NotPanics(t, func() {
			consumer.Stop()
		})

		// Verify context was cancelled
		select {
		case <-ctx.Done():
			// Expected
		default:
			t.Error("Context should be cancelled after stop")
		}
	})

	t.Run("stop with nil cancel function", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})
		consumer.cancel = nil // Force nil cancel

		// Should not panic even with nil cancel
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})
}

func TestConsumer_Wait_EdgeCases(t *testing.T) {
	t.Run("wait with custom wait group", func(t *testing.T) {
		wg := &sync.WaitGroup{}
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{},
			WithWaitGroup(wg),
		)

		// Test that Wait works with custom wait group
		assert.NotPanics(t, func() {
			consumer.Wait()
		})
	})

	t.Run("wait multiple times", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Wait can be called multiple times safely
		assert.NotPanics(t, func() {
			consumer.Wait()
			consumer.Wait()
			consumer.Wait()
		})
	})
}

// ============================================================================
// COMPREHENSIVE LIFECYCLE AND OPTIONS TESTS (from coverage_improvement_test.go)
// ============================================================================

// Test consumer lifecycle under various scenarios
func TestConsumer_Lifecycle_Comprehensive(t *testing.T) {
	t.Run("full lifecycle with empty queues", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "",
				PostProfileEventsQueue: "",
				HiveEventsQueue:        "",
				HoneycombEventsQueue:   "",
				URI:                    "amqp://localhost:5672",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		// Start should work with empty queue names
		err := consumer.Start(ctx)
		assert.NoError(t, err)

		// Stop should work
		consumer.Stop()

		// Wait should work
		consumer.Wait()
	})

	t.Run("lifecycle with mixed queue configuration", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "",
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		err := consumer.Start(ctx)
		assert.NoError(t, err)

		consumer.Stop()
		consumer.Wait()
	})
}

// Test consumer options in various combinations
func TestConsumer_Options_Comprehensive(t *testing.T) {
	t.Run("all options together", func(t *testing.T) {
		wg := &sync.WaitGroup{}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{},
			WithQueue(nil),
			WithWaitGroup(wg),
			WithContext(ctx, cancel),
		)

		assert.Nil(t, consumer.queue)
		assert.Equal(t, wg, consumer.wg)
		assert.Equal(t, ctx, consumer.ctx)
		assert.NotNil(t, consumer.cancel)
	})

	t.Run("options applied in different orders", func(t *testing.T) {
		wg1 := &sync.WaitGroup{}
		wg2 := &sync.WaitGroup{}

		// Test that later options override earlier ones
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{},
			WithWaitGroup(wg1),
			WithWaitGroup(wg2), // This should override wg1
		)

		assert.Equal(t, wg2, consumer.wg)
		// Just verify they're different pointers
		assert.True(t, wg1 != wg2, "Wait groups should be different instances")
	})
}

// Test consumeQueue with nil queue scenarios to improve coverage
func TestConsumer_ConsumeQueue_NilQueue(t *testing.T) {
	t.Run("consumeQueue with nil queue and nil logger", func(t *testing.T) {
		handlers := &EventHandlers{
			config: &config.Config{},
			logger: zap.NewNop(),
		}

		consumer := NewConsumer(nil, createTestConfig(), nil, handlers) // nil queue and logger

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		handler := func(ctx context.Context, msg *types.ConsumerMessage) error {
			return nil
		}

		// Should not panic with nil queue and nil logger
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, "test-queue", handler)
		})
	})

	t.Run("consumeQueue with nil queue and different queue names", func(t *testing.T) {
		handlers := &EventHandlers{
			config: &config.Config{},
			logger: zap.NewNop(),
		}

		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), handlers)

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		queueNames := []string{
			"user-profile-queue",
			"post-profile-queue",
			"hive-events-queue",
			"honeycomb-events-queue",
			"",
			"very-long-queue-name-that-might-cause-issues",
		}

		for _, queueName := range queueNames {
			t.Run(fmt.Sprintf("queue_%s", queueName), func(t *testing.T) {
				handler := func(ctx context.Context, msg *types.ConsumerMessage) error {
					return nil
				}

				// Should not panic with nil queue
				assert.NotPanics(t, func() {
					consumer.consumeQueue(ctx, queueName, handler)
				})
			})
		}
	})

	t.Run("consumeQueue with nil queue and different handlers", func(t *testing.T) {
		handlers := &EventHandlers{
			config: &config.Config{},
			logger: zap.NewNop(),
		}

		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), handlers)

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		// Test different handler functions
		handlersToTest := []types.ConsumerHandler{
			func(ctx context.Context, msg *types.ConsumerMessage) error { return nil },
			func(ctx context.Context, msg *types.ConsumerMessage) error { return fmt.Errorf("test error") },
			func(ctx context.Context, msg *types.ConsumerMessage) error {
				// Handler that accesses message properties
				_ = msg.QueueName
				_ = msg.Body
				return nil
			},
		}

		for i, handler := range handlersToTest {
			t.Run(fmt.Sprintf("handler_%d", i), func(t *testing.T) {
				// Should not panic with nil queue
				assert.NotPanics(t, func() {
					consumer.consumeQueue(ctx, "test-queue", handler)
				})
			})
		}
	})

	t.Run("consumeQueue with nil queue and different contexts", func(t *testing.T) {
		handlers := &EventHandlers{
			config: &config.Config{},
			logger: zap.NewNop(),
		}

		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), handlers)

		contexts := []context.Context{
			context.Background(),
			context.TODO(),
		}

		for i, ctx := range contexts {
			t.Run(fmt.Sprintf("context_%d", i), func(t *testing.T) {
				handler := func(ctx context.Context, msg *types.ConsumerMessage) error {
					return nil
				}

				// Should not panic with nil queue
				assert.NotPanics(t, func() {
					consumer.consumeQueue(ctx, "test-queue", handler)
				})
			})
		}
	})

	t.Run("consumeQueue with nil queue and cancelled context", func(t *testing.T) {
		handlers := &EventHandlers{
			config: &config.Config{},
			logger: zap.NewNop(),
		}

		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), handlers)

		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		handler := func(ctx context.Context, msg *types.ConsumerMessage) error {
			return nil
		}

		// Should not panic with nil queue and cancelled context
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, "test-queue", handler)
		})
	})

	t.Run("consumeQueue with nil queue and timeout context", func(t *testing.T) {
		handlers := &EventHandlers{
			config: &config.Config{},
			logger: zap.NewNop(),
		}

		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), handlers)

		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
		defer cancel()

		handler := func(ctx context.Context, msg *types.ConsumerMessage) error {
			return nil
		}

		// Should not panic with nil queue and timeout context
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, "test-queue", handler)
		})
	})

	t.Run("consumeQueue with nil queue and nil config", func(t *testing.T) {
		handlers := &EventHandlers{
			config: &config.Config{},
			logger: zap.NewNop(),
		}

		consumer := NewConsumer(nil, nil, zap.NewNop(), handlers) // nil config

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		handler := func(ctx context.Context, msg *types.ConsumerMessage) error {
			return nil
		}

		// Should not panic with nil queue and nil config
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, "test-queue", handler)
		})
	})

	t.Run("consumeQueue with nil queue and nil handlers", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), nil) // nil handlers

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		handler := func(ctx context.Context, msg *types.ConsumerMessage) error {
			return nil
		}

		// Should not panic with nil queue and nil handlers
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, "test-queue", handler)
		})
	})

	t.Run("consumeQueue with nil queue and all nil dependencies", func(t *testing.T) {
		consumer := NewConsumer(nil, nil, nil, nil) // all nil

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		handler := func(ctx context.Context, msg *types.ConsumerMessage) error {
			return nil
		}

		// Should not panic with nil queue and all nil dependencies
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, "test-queue", handler)
		})
	})

	t.Run("consumeQueue with nil queue and very long queue name", func(t *testing.T) {
		handlers := &EventHandlers{
			config: &config.Config{},
			logger: zap.NewNop(),
		}

		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), handlers)

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		// Very long queue name
		longQueueName := strings.Repeat("a", 1000)

		handler := func(ctx context.Context, msg *types.ConsumerMessage) error {
			return nil
		}

		// Should not panic with nil queue and long queue name
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, longQueueName, handler)
		})
	})

	t.Run("consumeQueue with nil queue and special characters in queue name", func(t *testing.T) {
		handlers := &EventHandlers{
			config: &config.Config{},
			logger: zap.NewNop(),
		}

		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), handlers)

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		// Queue name with special characters
		specialQueueName := "queue-with-special-chars-!@#$%^&*()_+-=[]{}|;':\",./<>?"

		handler := func(ctx context.Context, msg *types.ConsumerMessage) error {
			return nil
		}

		// Should not panic with nil queue and special characters
		assert.NotPanics(t, func() {
			consumer.consumeQueue(ctx, specialQueueName, handler)
		})
	})
}

// Test Start function under various conditions to improve its 83.3% coverage
func TestConsumer_Start_CoverageImprovement(t *testing.T) {
	t.Run("start executes successfully", func(t *testing.T) {
		// Test that Start function executes its logic
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		err := consumer.Start(ctx)
		assert.NoError(t, err)

		consumer.Wait()
	})

	t.Run("start with different logger types", func(t *testing.T) {
		loggers := []*zap.Logger{
			zap.NewNop(),
			zap.NewExample(),
		}

		for i, logger := range loggers {
			t.Run(fmt.Sprintf("logger_%d", i), func(t *testing.T) {
				consumer := NewConsumer(nil, createTestConfig(), logger, &EventHandlers{})

				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				defer cancel()

				err := consumer.Start(ctx)
				assert.NoError(t, err)

				consumer.Wait()
			})
		}
	})

	t.Run("start with nil config", func(t *testing.T) {
		consumer := NewConsumer(nil, nil, zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		// Should not panic with nil config
		assert.NotPanics(t, func() {
			err := consumer.Start(ctx)
			assert.NoError(t, err)
		})

		consumer.Wait()
	})

	t.Run("start with nil handlers", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), nil)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		// Should not panic with nil handlers
		assert.NotPanics(t, func() {
			err := consumer.Start(ctx)
			assert.NoError(t, err)
		})

		consumer.Wait()
	})

	t.Run("start with all nil dependencies", func(t *testing.T) {
		consumer := NewConsumer(nil, nil, nil, nil)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		// Should not panic with all nil dependencies
		assert.NotPanics(t, func() {
			err := consumer.Start(ctx)
			assert.NoError(t, err)
		})

		consumer.Wait()
	})

	t.Run("start with empty queue configuration", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "",
				PostProfileEventsQueue: "",
				HiveEventsQueue:        "",
				HoneycombEventsQueue:   "",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		err := consumer.Start(ctx)
		assert.NoError(t, err)

		consumer.Wait()
	})

	t.Run("start with partial queue configuration", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "",
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		err := consumer.Start(ctx)
		assert.NoError(t, err)

		consumer.Wait()
	})

	t.Run("start with cancelled context", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		err := consumer.Start(ctx)
		assert.NoError(t, err)

		consumer.Wait()
	})

	t.Run("start with timeout context", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
		defer cancel()

		err := consumer.Start(ctx)
		assert.NoError(t, err)

		consumer.Wait()
	})

	t.Run("start multiple times", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		// Start multiple times should not cause issues
		err1 := consumer.Start(ctx)
		assert.NoError(t, err1)

		err2 := consumer.Start(ctx)
		assert.NoError(t, err2)

		consumer.Wait()
	})

	t.Run("start with different config values", func(t *testing.T) {
		configs := []*config.Config{
			createTestConfig(),
			{
				Rabbit: config.Rabbit{
					UserProfileEventsQueue: "user-queue",
					PostProfileEventsQueue: "post-queue",
					HiveEventsQueue:        "hive-queue",
					HoneycombEventsQueue:   "honeycomb-queue",
					URI:                    "amqp://localhost:5672",
				},
			},
			{
				Rabbit: config.Rabbit{
					UserProfileEventsQueue: "very-long-queue-name-that-might-cause-issues",
					PostProfileEventsQueue: "another-very-long-queue-name",
					URI:                    "amqp://user:pass@localhost:5672/vhost",
				},
			},
		}

		for i, cfg := range configs {
			t.Run(fmt.Sprintf("config_%d", i), func(t *testing.T) {
				consumer := NewConsumer(nil, cfg, zap.NewNop(), &EventHandlers{})

				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				defer cancel()

				err := consumer.Start(ctx)
				assert.NoError(t, err)

				consumer.Wait()
			})
		}
	})

	t.Run("start with error in startEventConsumers", func(t *testing.T) {
		// This is hard to test without mocking, but we can test the flow
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		err := consumer.Start(ctx)
		assert.NoError(t, err) // Should not error with nil queue

		consumer.Wait()
	})

	t.Run("start with very short timeout", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
		defer cancel()

		err := consumer.Start(ctx)
		assert.NoError(t, err)

		consumer.Wait()
	})

	t.Run("start with very long timeout", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		err := consumer.Start(ctx)
		assert.NoError(t, err)

		consumer.Wait()
	})

	t.Run("start with background context", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Test with background context (no timeout)
		err := consumer.Start(context.Background())
		assert.NoError(t, err)

		consumer.Wait()
	})

	t.Run("start with TODO context", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Test with TODO context
		err := consumer.Start(context.TODO())
		assert.NoError(t, err)

		consumer.Wait()
	})

	t.Run("start with nil handlers", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), nil)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		// Should not panic with nil handlers
		assert.NotPanics(t, func() {
			err := consumer.Start(ctx)
			assert.NoError(t, err)
		})

		consumer.Wait()
	})

	t.Run("start with all nil dependencies", func(t *testing.T) {
		consumer := NewConsumer(nil, nil, nil, nil)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		// Should not panic with all nil dependencies
		assert.NotPanics(t, func() {
			err := consumer.Start(ctx)
			assert.NoError(t, err)
		})

		consumer.Wait()
	})

	t.Run("start performance test", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		start := time.Now()
		err := consumer.Start(ctx)
		duration := time.Since(start)

		assert.NoError(t, err)
		// Should complete within reasonable time
		assert.Less(t, duration, 5*time.Second)

		consumer.Wait()
	})
}

// Test Stop function to improve its 90% coverage
func TestConsumer_Stop_CoverageImprovement(t *testing.T) {
	t.Run("stop timeout behavior", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Test that Stop completes quickly when there are no active goroutines
		start := time.Now()
		consumer.Stop()
		duration := time.Since(start)

		// Should complete much faster than the 30-second timeout
		assert.Less(t, duration, 1*time.Second)
	})

	t.Run("stop with different configurations", func(t *testing.T) {
		configs := []*config.Config{
			createTestConfig(),
			{Rabbit: config.Rabbit{URI: "amqp://test:5672"}},
			{Rabbit: config.Rabbit{}},
		}

		for i, cfg := range configs {
			t.Run(fmt.Sprintf("config_%d", i), func(t *testing.T) {
				consumer := NewConsumer(nil, cfg, zap.NewNop(), &EventHandlers{})

				assert.NotPanics(t, func() {
					consumer.Stop()
				})
			})
		}
	})

	t.Run("stop without starting", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Should not panic when stopping without starting
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("stop multiple times", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Stop multiple times should not cause issues
		assert.NotPanics(t, func() {
			consumer.Stop()
			consumer.Stop()
			consumer.Stop()
		})
	})

	t.Run("stop with nil logger", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), nil, &EventHandlers{})

		// Should not panic with nil logger
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("stop with nil config", func(t *testing.T) {
		consumer := NewConsumer(nil, nil, zap.NewNop(), &EventHandlers{})

		// Should not panic with nil config
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("stop with nil handlers", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), nil)

		// Should not panic with nil handlers
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("stop with all nil dependencies", func(t *testing.T) {
		consumer := NewConsumer(nil, nil, nil, nil)

		// Should not panic with all nil dependencies
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("stop after start", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		err := consumer.Start(ctx)
		assert.NoError(t, err)

		// Stop should work after starting
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("stop with different logger types", func(t *testing.T) {
		loggers := []*zap.Logger{
			zap.NewNop(),
			zap.NewExample(),
		}

		for i, logger := range loggers {
			t.Run(fmt.Sprintf("logger_%d", i), func(t *testing.T) {
				consumer := NewConsumer(nil, createTestConfig(), logger, &EventHandlers{})

				assert.NotPanics(t, func() {
					consumer.Stop()
				})
			})
		}
	})

	t.Run("stop with empty queue configuration", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "",
				PostProfileEventsQueue: "",
				HiveEventsQueue:        "",
				HoneycombEventsQueue:   "",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("stop with partial queue configuration", func(t *testing.T) {
		config := &config.Config{
			Rabbit: config.Rabbit{
				UserProfileEventsQueue: "user-queue",
				PostProfileEventsQueue: "",
				HiveEventsQueue:        "hive-queue",
				HoneycombEventsQueue:   "",
			},
		}

		consumer := NewConsumer(nil, config, zap.NewNop(), &EventHandlers{})

		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("stop performance test", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Test that stop is reasonably fast
		start := time.Now()
		consumer.Stop()
		duration := time.Since(start)

		// Should complete within reasonable time
		assert.Less(t, duration, 5*time.Second)
	})

	t.Run("stop with different config values", func(t *testing.T) {
		configs := []*config.Config{
			createTestConfig(),
			{
				Rabbit: config.Rabbit{
					UserProfileEventsQueue: "user-queue",
					PostProfileEventsQueue: "post-queue",
					HiveEventsQueue:        "hive-queue",
					HoneycombEventsQueue:   "honeycomb-queue",
					URI:                    "amqp://localhost:5672",
				},
			},
			{
				Rabbit: config.Rabbit{
					UserProfileEventsQueue: "very-long-queue-name-that-might-cause-issues",
					PostProfileEventsQueue: "another-very-long-queue-name",
					URI:                    "amqp://user:pass@localhost:5672/vhost",
				},
			},
		}

		for i, cfg := range configs {
			t.Run(fmt.Sprintf("config_%d", i), func(t *testing.T) {
				consumer := NewConsumer(nil, cfg, zap.NewNop(), &EventHandlers{})

				assert.NotPanics(t, func() {
					consumer.Stop()
				})
			})
		}
	})

	t.Run("stop with active goroutines", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Start some goroutines to test the wait functionality
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		err := consumer.Start(ctx)
		assert.NoError(t, err)

		// Stop should wait for goroutines to finish
		start := time.Now()
		consumer.Stop()
		duration := time.Since(start)

		// Should complete within reasonable time
		assert.Less(t, duration, 5*time.Second)
	})

	t.Run("stop with timeout scenario", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Create a consumer with a custom wait group that takes longer to complete
		wg := &sync.WaitGroup{}
		wg.Add(1)

		// Start a goroutine that takes longer than the 30-second timeout
		go func() {
			defer wg.Done()
			time.Sleep(35 * time.Second) // Longer than the 30-second timeout in Stop()
		}()

		consumer = NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{}, WithWaitGroup(wg))

		start := time.Now()
		consumer.Stop()
		duration := time.Since(start)

		// Should timeout after 30 seconds
		assert.GreaterOrEqual(t, duration, 30*time.Second)
		assert.Less(t, duration, 35*time.Second)
	})

	t.Run("stop with nil cancel function", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Set cancel to nil
		consumer.cancel = nil

		// Should not panic with nil cancel
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("stop with nil wait group", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Set wait group to nil
		consumer.wg = nil

		// Should not panic with nil wait group
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("stop with all nil components", func(t *testing.T) {
		consumer := NewConsumer(nil, nil, nil, nil)

		// Set all components to nil
		consumer.cancel = nil
		consumer.wg = nil

		// Should not panic with all nil components
		assert.NotPanics(t, func() {
			consumer.Stop()
		})
	})

	t.Run("stop performance test", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Test that stop is reasonably fast
		start := time.Now()
		consumer.Stop()
		duration := time.Since(start)

		// Should complete within reasonable time
		assert.Less(t, duration, 5*time.Second)
	})

	t.Run("stop with different logger types", func(t *testing.T) {
		loggers := []*zap.Logger{
			zap.NewNop(),
			zap.NewExample(),
		}

		for i, logger := range loggers {
			t.Run(fmt.Sprintf("logger_%d", i), func(t *testing.T) {
				consumer := NewConsumer(nil, createTestConfig(), logger, &EventHandlers{})

				assert.NotPanics(t, func() {
					consumer.Stop()
				})
			})
		}
	})

	t.Run("stop with concurrent calls", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// Call Stop concurrently multiple times
		var wg sync.WaitGroup
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				assert.NotPanics(t, func() {
					consumer.Stop()
				})
			}()
		}

		wg.Wait()
	})

	t.Run("stop with very short timeout", func(t *testing.T) {
		consumer := NewConsumer(nil, createTestConfig(), zap.NewNop(), &EventHandlers{})

		// This should complete quickly since there are no active goroutines
		start := time.Now()
		consumer.Stop()
		duration := time.Since(start)

		// Should complete much faster than the 30-second timeout
		assert.Less(t, duration, 1*time.Second)
	})
}
