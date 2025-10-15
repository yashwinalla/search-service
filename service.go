package handlers

import (
	"github.com/hivemindd/kit/gcs"
	"github.com/hivemindd/search-service/config"
	"github.com/hivemindd/search-service/internal/search"
	"github.com/hivemindd/search-service/internal/store"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.uber.org/zap"
)

// Service struct holds all variables common to all handlers.
// That is why members have to be safe for concurrent use and do not cause race conditions!
type Service struct {
	ServiceName    string
	Config         *config.Config
	SearchClient   *search.SearchClient
	Logger         *zap.Logger
	Db             *store.PostgresStore
	TracerProvider *trace.TracerProvider
	GCSClient      *gcs.GCSClient
}
