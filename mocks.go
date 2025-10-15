package consumer

import (
	"context"
	"sync"

	"github.com/hivemindd/search-service/internal/model"
)

// We don't need queue mocks since we're using concrete types with nil checks

// MockSearchService implements SearchServiceInterface for testing
type MockSearchService struct {
	saveError error
	saveCalls []model.SearchVector
	mu        sync.Mutex
}

func NewMockSearchService() *MockSearchService {
	return &MockSearchService{}
}

func (m *MockSearchService) SaveSearchVector(ctx context.Context, vector *model.SearchVector) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.saveError != nil {
		return m.saveError
	}

	m.saveCalls = append(m.saveCalls, *vector)
	return nil
}

func (m *MockSearchService) SetSaveError(err error) {
	m.saveError = err
}

func (m *MockSearchService) GetSaveCalls() []model.SearchVector {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]model.SearchVector{}, m.saveCalls...)
}

// MockEmbeddingService implements EmbeddingServiceInterface for testing
type MockEmbeddingService struct {
	embedding     []float64
	generateError error
	generateCalls []string
	mu            sync.Mutex
}

func NewMockEmbeddingService() *MockEmbeddingService {
	return &MockEmbeddingService{
		embedding: []float64{0.1, 0.2, 0.3}, // Default embedding
	}
}

func (m *MockEmbeddingService) GenerateEmbedding(ctx context.Context, text string) ([]float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.generateCalls = append(m.generateCalls, text)

	if m.generateError != nil {
		return nil, m.generateError
	}

	return m.embedding, nil
}

func (m *MockEmbeddingService) SetEmbedding(embedding []float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.embedding = embedding
}

func (m *MockEmbeddingService) SetGenerateError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.generateError = err
}

func (m *MockEmbeddingService) GetGenerateCalls() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string{}, m.generateCalls...)
}
