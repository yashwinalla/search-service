package consumer

import (
	"context"

	"github.com/hivemindd/search-service/internal/model"
)

// SearchServiceInterface abstracts search service operations
type SearchServiceInterface interface {
	SaveSearchVector(ctx context.Context, vector *model.SearchVector) error
}

// EmbeddingServiceInterface abstracts embedding service operations
type EmbeddingServiceInterface interface {
	GenerateEmbedding(ctx context.Context, text string) ([]float64, error)
}
