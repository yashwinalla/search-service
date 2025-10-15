package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/hivemindd/search-service/config"
	"github.com/hivemindd/search-service/internal/embedding"
	"github.com/hivemindd/search-service/internal/model"
	"github.com/hivemindd/search-service/internal/search"
	"github.com/hivemindd/search-service/internal/types"
	"go.uber.org/zap"
)

type EventHandlers struct {
	searchService    *search.SearchClient
	embeddingService *embedding.EmbeddingService
	logger           *zap.Logger
	config           *config.Config
}

func NewEventHandlers(config *config.Config, logger *zap.Logger, searchService *search.SearchClient, embeddingService *embedding.EmbeddingService) *EventHandlers {
	return &EventHandlers{
		config:           config,
		logger:           logger,
		searchService:    searchService,
		embeddingService: embeddingService,
	}
}

func (h *EventHandlers) HandleUserProfile(ctx context.Context, message *types.ConsumerMessage) error {
	var event types.UserProfileEvent
	if err := json.Unmarshal(message.Body, &event); err != nil {
		return fmt.Errorf("failed to unmarshal user profile event: %w", err)
	}

	h.logger.Info("Processing user profile event",
		zap.String("userID", event.UserID),
		zap.String("onboardingStatus", event.OnboardingStatus),
	)
	err := h.handleSearchVector(ctx, event)
	if err != nil {
		return fmt.Errorf("failed to handle search vector in HandleUserProfile: %w", err)
	}

	h.logger.Info("Successfully processed user profile event")

	return nil
}

func (h *EventHandlers) HandlePost(ctx context.Context, message *types.ConsumerMessage) error {
	var event types.PostEvent
	if err := json.Unmarshal(message.Body, &event); err != nil {
		return fmt.Errorf("failed to unmarshal post event: %w", err)
	}

	h.logger.Info("Processing post event",
		zap.String("authorID", event.AuthorID),
		zap.String("postType", event.PostType),
		zap.String("postID", event.PostID),
		zap.String("postTitle", event.PostTitle),
	)

	postType := h.determinePostType(event.PostType)
	if postType == model.InvalidPostType {
		h.logger.Error("Invalid post type",
			zap.String("postType", event.PostType))
		return fmt.Errorf("invalid post type: %s", event.PostType)
	}

	err := h.handleSearchVector(ctx, event)
	if err != nil {
		return fmt.Errorf("failed to handle search vector in HandlePost: %w", err)
	}

	h.logger.Info("Successfully processed post event")

	return nil
}

func (h *EventHandlers) HandleHive(ctx context.Context, message *types.ConsumerMessage) error {
	var event types.HiveEvent
	if err := json.Unmarshal(message.Body, &event); err != nil {
		return fmt.Errorf("failed to unmarshal hive event: %w", err)
	}

	h.logger.Info("Processing hive event",
		zap.String("hiveID", event.HiveID),
		zap.String("hiveName", event.HiveName),
	)

	err := h.handleSearchVector(ctx, event)
	if err != nil {
		return fmt.Errorf("failed to handle search vector in HandleHive: %w", err)
	}

	h.logger.Info("Successfully processed hive event")

	return nil
}

func (h *EventHandlers) HandleHoneycomb(ctx context.Context, message *types.ConsumerMessage) error {
	var events []types.HoneycombEvent
	if err := json.Unmarshal(message.Body, &events); err != nil {
		return fmt.Errorf("failed to unmarshal honeycomb event: %w", err)
	}

	for _, event := range events {
		h.logger.Info("Processing honeycomb event",
			zap.String("honeycombID", event.HoneycombID),
			zap.String("honeycombName", event.HoneycombName),
		)

		err := h.handleSearchVector(ctx, event)
		if err != nil {
			return fmt.Errorf("failed to handle search vector in HandleHoneycomb: %w", err)
		}
	}

	h.logger.Info("Successfully processed honeycomb event")

	return nil
}

func (h *EventHandlers) handleSearchVector(ctx context.Context, event interface{}) error {
	if h.searchService == nil {
		return fmt.Errorf("search service not initialized")
	}

	searchVector, err := eventToSearchVector(event)
	if err != nil {
		return fmt.Errorf("failed to convert event to search vector: %w", err)
	}

	// Use the new SaveSearchVector method
	err = h.searchService.SaveSearchVector(ctx, searchVector)
	if err != nil {
		return fmt.Errorf("failed to save search vector in handleSearchVector: %w", err)
	}

	go func() {
		embeddings, err := h.generateEmbedding(searchVector.SearchableText)
		if err != nil {
			h.logger.Error("Failed to generate embedding",
				zap.String("contentType", string(searchVector.ContentType)),
				zap.String("contentID", searchVector.ContentID),
				zap.Error(err))
			return
		}

		// Update the search vector with embeddings
		searchVector.Embedding = embeddings
		err = h.searchService.SaveSearchVector(ctx, searchVector)
		if err != nil {
			h.logger.Error("Failed to update search vector with embeddings",
				zap.String("contentType", string(searchVector.ContentType)),
				zap.String("contentID", searchVector.ContentID),
				zap.Error(err))
		}
	}()

	return nil
}

func (h *EventHandlers) determinePostType(postType string) model.PostType {
	switch postType {
	case "hive_post":
		return model.HivePost
	case "expert_post":
		return model.ExpertPost
	default:
		return model.InvalidPostType
	}
}

func eventToSearchVector(event interface{}) (*model.SearchVector, error) {
	switch e := event.(type) {
	case types.UserProfileEvent:
		return convertUserProfileEvent(e)
	case *types.UserProfileEvent:
		return convertUserProfileEvent(*e)
	case types.PostEvent:
		return convertPostEvent(e)
	case *types.PostEvent:
		return convertPostEvent(*e)
	case types.HiveEvent:
		return convertHiveEvent(e)
	case *types.HiveEvent:
		return convertHiveEvent(*e)
	case types.HoneycombEvent:
		return convertHoneycombEvent(e)
	case *types.HoneycombEvent:
		return convertHoneycombEvent(*e)
	default:
		return nil, fmt.Errorf("unsupported event type: %T", event)
	}
}

func (h *EventHandlers) generateEmbedding(text string) (*string, error) {
	if h.embeddingService == nil {
		return nil, fmt.Errorf("embedding service not initialized. Call InitEmbeddingService() first")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	embedding, err := h.embeddingService.GenerateEmbedding(ctx, text)
	if err != nil {
		return nil, err
	}

	// Convert to PostgreSQL vector format
	// PostgreSQL vector expects format like "[0.1,0.2,0.3,...]"
	embeddingJSON, err := json.Marshal(embedding)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal embedding: %w", err)
	}

	// Convert JSON array to PostgreSQL vector format
	vectorStr := strings.ReplaceAll(string(embeddingJSON), " ", "")
	return &vectorStr, nil
}

// Convert UserProfileEvent to SearchVector
func convertUserProfileEvent(event types.UserProfileEvent) (*model.SearchVector, error) {

	// Build searchable text for keyword search
	searchableText := buildUserSearchableText(event)

	return &model.SearchVector{
		ContentType:    model.ContentTypeUserProfile,
		ContentID:      event.UserID,
		SearchableText: searchableText,
	}, nil
}

// Convert PostEvent to SearchVector
func convertPostEvent(event types.PostEvent) (*model.SearchVector, error) {

	// For posts, searchable text is primarily the title
	// Later you can expand this to include content, hashtags, etc.
	searchableText := event.PostTitle

	var contentType = model.ContentTypeExpertPost
	if event.PostType == string(model.HivePost) {
		contentType = model.ContentTypeHivePost
	}

	return &model.SearchVector{
		ContentType:    contentType,
		ContentID:      event.PostID,
		SearchableText: searchableText,
	}, nil
}

// Convert HiveEvent to SearchVector
func convertHiveEvent(event types.HiveEvent) (*model.SearchVector, error) {

	searchableText := event.HiveName

	return &model.SearchVector{
		ContentType:    model.ContentTypeHive,
		ContentID:      event.HiveID,
		SearchableText: searchableText,
	}, nil
}

// Convert HoneycombEvent to SearchVector
func convertHoneycombEvent(event types.HoneycombEvent) (*model.SearchVector, error) {

	searchableText := event.HoneycombName

	return &model.SearchVector{
		ContentType:    model.ContentTypeHoneycomb,
		ContentID:      event.HoneycombID,
		SearchableText: searchableText,
	}, nil
}

// Helper function to build searchable text for users
func buildUserSearchableText(event types.UserProfileEvent) string {
	var parts []string

	// Add name components
	if event.FirstName != "" {
		parts = append(parts, strings.TrimSpace(event.FirstName))
	}
	if event.LastName != "" {
		parts = append(parts, strings.TrimSpace(event.LastName))
	}

	// Add username (without @ if present)
	if event.Username != "" {
		username := strings.TrimSpace(event.Username)
		username = strings.TrimPrefix(username, "@")
		parts = append(parts, username)
	}

	return strings.Join(parts, " ")
}
