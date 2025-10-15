package search

import (
	"context"

	"github.com/hivemindd/search-service/internal/model"
)

type AggregateStoreTx interface {
	AggregateRepository
	Transactional
}

// AggregateRepository aggregates repos.
type AggregateRepository interface {
	SearchStore
	MetadataStore
}

// Transactional defines transaction methods.
type Transactional interface {
	InTx(context.Context, TxF) error
}
type TxF func(ctx context.Context, repo AggregateStoreTx) error

// searchStore defines methods for search entity.
type SearchStore interface {
	CreateOrUpdateSearchVector(ctx context.Context, args *model.SearchVector) (uint, error)
	UpdateSearchVectorEmbeddings(ctx context.Context, id uint, embeddings string) error

	SearchHives(ctx context.Context, query string, filter model.HiveSearchFilter, offset int, limit int) (int64, []model.SearchVector, error)
	SearchHoneycombs(ctx context.Context, query string, filter model.HoneycombsSearchFilter, offset int, limit int) (int64, []model.SearchVector, error)
	SearchPosts(ctx context.Context, query string, filter model.PostSearchFilter, offset int, limit int) (int64, []model.SearchVector, error)
	SearchExperts(ctx context.Context, query string, filter model.ExpertSearchFilter, offset int, limit int) (int64, []model.SearchVector, error)
}

type MetadataStore interface {
	GetHivePosts(ctx context.Context, userID, userOnboardingStatus string, hivePostIDs []string) ([]model.PostResponse, error)
	GetExpertPosts(ctx context.Context, userID, userOnboardingStatus string, expertPostIDs []string) ([]model.PostResponse, error)
	GetHives(ctx context.Context, userID string, hiveIDs []string) ([]model.HivesResponse, error)
	GetExperts(ctx context.Context, userID string, expertIDs []string) ([]model.ExpertResponse, error)
	GetHoneycombs(ctx context.Context, honeycombIDs []string) ([]model.HoneycombsResponse, error)

	GetExpertsShortProfile(ctx context.Context, expertIDs []string) ([]model.ExpertShortResponse, error)
	GetHivesShortProfile(ctx context.Context, hiveIDs []string) ([]model.HiveShortResponse, error)
	GetHoneycombsShortProfile(ctx context.Context, honeycombIDs []string) ([]model.HoneycombsResponse, error)

	GetRelatedExperts(ctx context.Context, userID string) ([]model.RelatedExpertResponse, error)
	GetRelatedHives(ctx context.Context, hiveIDs []string) ([]model.RelatedHivesResponse, error)
	GetRelatedHoneycombs(ctx context.Context, honeycombIDs []string) ([]model.RelatedHoneycombsResponse, error)

	GetHivesForSearchedPosts(ctx context.Context, query string, hiveName *string, offset int, limit int) ([]model.RelatedHivesResponse, error)
	GetHoneycombsForSearchedPosts(ctx context.Context, query string, honeycombName *string, offset int, limit int) ([]model.RelatedHoneycombsResponse, error)
	GetExpertsForSearchedPosts(ctx context.Context, query string, expertName *string, offset int, limit int) ([]model.UserShortResponse, error)
	GetSkillsForSearchedExperts(ctx context.Context, query string, skillName *string, offset int, limit int) ([]model.SkillResponse, error)
	GetCitiesForSearchedExperts(ctx context.Context, query string, cityName *string, inUsaOnly *bool, offset int, limit int) ([]string, error)
}
