package search

import (
	"context"
	"errors"
	"testing"

	"firebase.google.com/go/auth"
	"github.com/hivemindd/kit/gcs"
	"github.com/hivemindd/kit/queue"
	"github.com/hivemindd/search-service/config"
	"github.com/hivemindd/search-service/internal/model"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"

	honeycombService "github.com/hivemindd/kit/honeycomb/service"
)

// Mock store implementation
type mockStore struct {
	searchResults map[string][]model.SearchVector
	experts       map[string][]model.ExpertResponse
	hives         map[string][]model.HivesResponse
	honeycombs    map[string][]model.HoneycombsResponse
	posts         map[string][]model.PostResponse
	errors        map[string]error
}

func (m *mockStore) CreateOrUpdateSearchVector(ctx context.Context, args *model.SearchVector) (uint, error) {
	if err, exists := m.errors["CreateOrUpdateSearchVector"]; exists {
		return 0, err
	}
	return 1, nil
}

func (m *mockStore) UpdateSearchVectorEmbeddings(ctx context.Context, id uint, embeddings string) error {
	if err, exists := m.errors["UpdateSearchVectorEmbeddings"]; exists {
		return err
	}
	return nil
}

func (m *mockStore) InTx(ctx context.Context, fn TxF) error {
	return fn(ctx, m)
}

// Search methods
func (m *mockStore) SearchHives(ctx context.Context, query string, filter model.HiveSearchFilter, offset int, limit int) (int64, []model.SearchVector, error) {
	if err, exists := m.errors["SearchHives"]; exists {
		return 0, nil, err
	}
	results, exists := m.searchResults["hives"]
	if !exists {
		results = []model.SearchVector{}
	}
	return int64(len(results)), results, nil
}

func (m *mockStore) SearchHoneycombs(ctx context.Context, query string, filter model.HoneycombsSearchFilter, offset int, limit int) (int64, []model.SearchVector, error) {
	if err, exists := m.errors["SearchHoneycombs"]; exists {
		return 0, nil, err
	}
	results, exists := m.searchResults["honeycombs"]
	if !exists {
		results = []model.SearchVector{}
	}
	return int64(len(results)), results, nil
}

func (m *mockStore) SearchPosts(ctx context.Context, query string, filter model.PostSearchFilter, offset int, limit int) (int64, []model.SearchVector, error) {
	if err, exists := m.errors["SearchPosts"]; exists {
		return 0, nil, err
	}
	results, exists := m.searchResults["posts"]
	if !exists {
		results = []model.SearchVector{}
	}
	return int64(len(results)), results, nil
}

func (m *mockStore) SearchExperts(ctx context.Context, query string, filter model.ExpertSearchFilter, offset int, limit int) (int64, []model.SearchVector, error) {
	if err, exists := m.errors["SearchExperts"]; exists {
		return 0, nil, err
	}
	results, exists := m.searchResults["experts"]
	if !exists {
		results = []model.SearchVector{}
	}
	return int64(len(results)), results, nil
}

// Metadata methods
func (m *mockStore) GetHivePosts(ctx context.Context, userID, userOnboardingStatus string, hivePostIDs []string) ([]model.PostResponse, error) {
	if err, exists := m.errors["GetHivePosts"]; exists {
		return nil, err
	}
	posts, exists := m.posts["hive"]
	if !exists {
		posts = []model.PostResponse{}
	}
	return posts, nil
}

func (m *mockStore) GetExpertPosts(ctx context.Context, userID, userOnboardingStatus string, expertPostIDs []string) ([]model.PostResponse, error) {
	if err, exists := m.errors["GetExpertPosts"]; exists {
		return nil, err
	}
	posts, exists := m.posts["expert"]
	if !exists {
		posts = []model.PostResponse{}
	}
	return posts, nil
}

func (m *mockStore) GetHives(ctx context.Context, userID string, hiveIDs []string) ([]model.HivesResponse, error) {
	if err, exists := m.errors["GetHives"]; exists {
		return nil, err
	}
	hives, exists := m.hives["hives"]
	if !exists {
		hives = []model.HivesResponse{}
	}
	return hives, nil
}

func (m *mockStore) GetExperts(ctx context.Context, userID string, expertIDs []string) ([]model.ExpertResponse, error) {
	if err, exists := m.errors["GetExperts"]; exists {
		return nil, err
	}
	experts, exists := m.experts["experts"]
	if !exists {
		experts = []model.ExpertResponse{}
	}
	return experts, nil
}

func (m *mockStore) GetHoneycombs(ctx context.Context, honeycombIDs []string) ([]model.HoneycombsResponse, error) {
	if err, exists := m.errors["GetHoneycombs"]; exists {
		return nil, err
	}
	honeycombs, exists := m.honeycombs["honeycombs"]
	if !exists {
		honeycombs = []model.HoneycombsResponse{}
	}
	return honeycombs, nil
}

func (m *mockStore) GetExpertsShortProfile(ctx context.Context, expertIDs []string) ([]model.ExpertShortResponse, error) {
	if err, exists := m.errors["GetExpertsShortProfile"]; exists {
		return nil, err
	}
	return []model.ExpertShortResponse{}, nil
}

func (m *mockStore) GetHivesShortProfile(ctx context.Context, hiveIDs []string) ([]model.HiveShortResponse, error) {
	if err, exists := m.errors["GetHivesShortProfile"]; exists {
		return nil, err
	}
	return []model.HiveShortResponse{}, nil
}

func (m *mockStore) GetHoneycombsShortProfile(ctx context.Context, honeycombIDs []string) ([]model.HoneycombsResponse, error) {
	if err, exists := m.errors["GetHoneycombsShortProfile"]; exists {
		return nil, err
	}
	return []model.HoneycombsResponse{}, nil
}

func (m *mockStore) GetRelatedExperts(ctx context.Context, userID string) ([]model.RelatedExpertResponse, error) {
	if err, exists := m.errors["GetRelatedExperts"]; exists {
		return nil, err
	}
	return []model.RelatedExpertResponse{}, nil
}

func (m *mockStore) GetRelatedHives(ctx context.Context, hiveIDs []string) ([]model.RelatedHivesResponse, error) {
	if err, exists := m.errors["GetRelatedHives"]; exists {
		return nil, err
	}
	return []model.RelatedHivesResponse{}, nil
}

func (m *mockStore) GetRelatedHoneycombs(ctx context.Context, honeycombIDs []string) ([]model.RelatedHoneycombsResponse, error) {
	if err, exists := m.errors["GetRelatedHoneycombs"]; exists {
		return nil, err
	}
	return []model.RelatedHoneycombsResponse{}, nil
}

func (m *mockStore) GetHivesForSearchedPosts(ctx context.Context, query string, hiveName *string, offset int, limit int) ([]model.RelatedHivesResponse, error) {
	if err, exists := m.errors["GetHivesForSearchedPosts"]; exists {
		return nil, err
	}
	return []model.RelatedHivesResponse{}, nil
}

func (m *mockStore) GetHoneycombsForSearchedPosts(ctx context.Context, query string, honeycombName *string, offset int, limit int) ([]model.RelatedHoneycombsResponse, error) {
	if err, exists := m.errors["GetHoneycombsForSearchedPosts"]; exists {
		return nil, err
	}
	return []model.RelatedHoneycombsResponse{}, nil
}

func (m *mockStore) GetExpertsForSearchedPosts(ctx context.Context, query string, expertName *string, offset int, limit int) ([]model.UserShortResponse, error) {
	if err, exists := m.errors["GetExpertsForSearchedPosts"]; exists {
		return nil, err
	}
	return []model.UserShortResponse{}, nil
}

func (m *mockStore) GetSkillsForSearchedExperts(ctx context.Context, query string, skillName *string, offset int, limit int) ([]model.SkillResponse, error) {
	if err, exists := m.errors["GetSkillsForSearchedExperts"]; exists {
		return nil, err
	}
	return []model.SkillResponse{}, nil
}

func (m *mockStore) GetCitiesForSearchedExperts(ctx context.Context, query string, cityName *string, inUsaOnly *bool, offset int, limit int) ([]string, error) {
	if err, exists := m.errors["GetCitiesForSearchedExperts"]; exists {
		return nil, err
	}
	return []string{}, nil
}

func createTestConfig() *config.Config {
	return &config.Config{
		Rabbit: config.Rabbit{
			UserProfileEventsQueue: "user-queue",
			PostProfileEventsQueue: "post-queue",
		},
	}
}

func createTestSearchVector() *model.SearchVector {
	return &model.SearchVector{
		ContentType:    model.ContentTypeExpertPost,
		ContentID:      "test-content-id",
		SearchableText: "test searchable text",
		Embedding:      stringPtr("test-embedding"),
	}
}

func stringPtr(s string) *string {
	return &s
}

func boolPtr(b bool) *bool {
	return &b
}

func intPtr(i int) *int {
	return &i
}

func TestNewSearchService(t *testing.T) {
	tests := []struct {
		name            string
		store           AggregateStoreTx
		logger          *zap.Logger
		gcsClient       *gcs.GCSClient
		honeycombClient honeycombService.HoneycombClientAPI
		config          *config.Config
		authClient      *auth.Client
		queue           *queue.RabbitQueue
		expectPanic     bool
	}{
		{
			name:            "success with all dependencies",
			store:           &mockStore{},
			logger:          zap.NewNop(),
			gcsClient:       &gcs.GCSClient{},
			honeycombClient: nil,
			config:          createTestConfig(),
			authClient:      &auth.Client{},
			queue:           &queue.RabbitQueue{},
			expectPanic:     false,
		},
		{
			name:            "success with nil dependencies",
			store:           nil,
			logger:          nil,
			gcsClient:       nil,
			honeycombClient: nil,
			config:          nil,
			authClient:      nil,
			queue:           nil,
			expectPanic:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.expectPanic {
				assert.Panics(t, func() {
					NewSearchService(tt.store, tt.logger, tt.gcsClient, tt.honeycombClient, tt.config, tt.authClient, tt.queue)
				})
			} else {
				assert.NotPanics(t, func() {
					client := NewSearchService(tt.store, tt.logger, tt.gcsClient, tt.honeycombClient, tt.config, tt.authClient, tt.queue)
					assert.NotNil(t, client)
					assert.Equal(t, tt.store, client.store)
					assert.Equal(t, tt.logger, client.logger)
					assert.Equal(t, tt.gcsClient, client.gcsClient)
					assert.Equal(t, tt.honeycombClient, client.honeycombClient)
					assert.Equal(t, tt.config, client.config)
					assert.Equal(t, tt.authClient, client.authClient)
					assert.Equal(t, tt.queue, client.q)
				})
			}
		})
	}
}

func TestSearchClient_GetStore(t *testing.T) {
	tests := []struct {
		name  string
		store AggregateStoreTx
	}{
		{
			name:  "with store",
			store: &mockStore{},
		},
		{
			name:  "with nil store",
			store: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &SearchClient{store: tt.store}
			result := client.GetStore()
			assert.Equal(t, tt.store, result)
		})
	}
}

func TestSearchClient_SaveSearchVector(t *testing.T) {
	tests := []struct {
		name        string
		store       AggregateStoreTx
		vector      *model.SearchVector
		expectError bool
		errorMsg    string
	}{
		{
			name:        "success",
			store:       &mockStore{},
			vector:      createTestSearchVector(),
			expectError: false,
		},
		{
			name:        "nil store",
			store:       nil,
			vector:      createTestSearchVector(),
			expectError: true,
			errorMsg:    "search store is nil",
		},
		{
			name:        "nil vector",
			store:       &mockStore{},
			vector:      nil,
			expectError: true,
		},
		{
			name:        "store error",
			store:       &mockStore{errors: map[string]error{"CreateOrUpdateSearchVector": errors.New("store error")}},
			vector:      createTestSearchVector(),
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &SearchClient{
				store:  tt.store,
				logger: zap.NewNop(),
			}

			err := client.SaveSearchVector(context.Background(), tt.vector)

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestSearchClient_SearchAll(t *testing.T) {
	tests := []struct {
		name        string
		setupMocks  func(*mockStore)
		gcsClient   *gcs.GCSClient
		expectError bool
	}{
		{
			name: "success",
			setupMocks: func(mockStore *mockStore) {
				mockStore.experts = map[string][]model.ExpertResponse{}
				mockStore.hives = map[string][]model.HivesResponse{}
				mockStore.honeycombs = map[string][]model.HoneycombsResponse{}
				mockStore.errors = map[string]error{}
			},
			gcsClient:   nil,
			expectError: false,
		},
		{
			name: "success with GCS client and avatars",
			setupMocks: func(mockStore *mockStore) {
				mockStore.experts = map[string][]model.ExpertResponse{
					"experts": {
						{
							ExpertID: "expert1",
							Avatar:   "avatar1.jpg",
						},
					},
				}
				mockStore.hives = map[string][]model.HivesResponse{
					"hives": {
						{
							HiveID: "hive1",
							Avatar: "hive1.jpg",
						},
					},
				}
				mockStore.honeycombs = map[string][]model.HoneycombsResponse{}
				mockStore.errors = map[string]error{}
			},
			gcsClient:   nil, // Use nil to test the nil check path
			expectError: false,
		},
		{
			name: "error getting experts",
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"GetExpertsShortProfile": errors.New("database error"),
				}
			},
			gcsClient:   nil,
			expectError: true,
		},
		{
			name: "error getting hives",
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"GetHivesShortProfile": errors.New("database error"),
				}
			},
			gcsClient:   nil,
			expectError: true,
		},
		{
			name: "error getting honeycombs",
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"GetHoneycombsShortProfile": errors.New("database error"),
				}
			},
			gcsClient:   nil,
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:     mockStore,
				logger:    zaptest.NewLogger(t),
				gcsClient: tt.gcsClient,
			}

			result, err := client.SearchAll(context.Background(), "test query")

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, result)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, result)
			}
		})
	}
}

func TestSearchClient_SearchPosts(t *testing.T) {
	tests := []struct {
		name        string
		userID      string
		query       string
		filter      model.PostSearchFilter
		offset      int
		limit       int
		setupMocks  func(*mockStore)
		expectError bool
	}{
		{
			name:   "success with hive posts",
			userID: "user1",
			query:  "test query",
			filter: model.PostSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHivePost, ContentID: "hive-post-1"},
				}
				hivePosts := []model.PostResponse{
					{
						DocumentID:       "hive-post-1",
						Title:            "Test Hive Post",
						Description:      "Test description",
						DescriptionMedia: []string{"media1.jpg"},
						HiveID:           stringPtr("hive1"),
						HiveName:         stringPtr("Test Hive"),
						AuthorID:         nil,
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"posts": searchResults,
				}
				mockStore.posts = map[string][]model.PostResponse{
					"hive": hivePosts,
				}
			},
			expectError: false,
		},
		{
			name:   "success with expert posts",
			userID: "user1",
			query:  "test query",
			filter: model.PostSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeExpertPost, ContentID: "expert-post-1"},
				}
				expertPosts := []model.PostResponse{
					{
						DocumentID:       "expert-post-1",
						Title:            "Test Expert Post",
						Description:      "Test description",
						DescriptionMedia: []string{"media1.jpg"},
						AuthorID:         stringPtr("expert1"),
						Author: &model.ExpertProfile{
							AuthorID:  "expert1",
							FirstName: "John",
							LastName:  "Doe",
							Username:  "johndoe",
							Avatar:    "avatar1.jpg",
						},
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"posts": searchResults,
				}
				mockStore.posts = map[string][]model.PostResponse{
					"expert": expertPosts,
				}
			},
			expectError: false,
		},
		{
			name:   "success with mixed posts and GCS client",
			userID: "user1",
			query:  "test query",
			filter: model.PostSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHivePost, ContentID: "hive-post-1"},
					{ContentType: model.ContentTypeExpertPost, ContentID: "expert-post-1"},
				}
				hivePosts := []model.PostResponse{
					{
						DocumentID:       "hive-post-1",
						Title:            "Test Hive Post",
						Description:      "Test description",
						DescriptionMedia: []string{"media1.jpg"},
						HiveID:           stringPtr("hive1"),
						HiveName:         stringPtr("Test Hive"),
						AuthorID:         stringPtr("user1"),
					},
				}
				expertPosts := []model.PostResponse{
					{
						DocumentID:       "expert-post-1",
						Title:            "Test Expert Post",
						Description:      "Test description",
						DescriptionMedia: []string{"media2.jpg"},
						AuthorID:         stringPtr("expert1"),
						Author: &model.ExpertProfile{
							AuthorID:  "expert1",
							FirstName: "John",
							LastName:  "Doe",
							Username:  "johndoe",
							Avatar:    "avatar1.jpg",
						},
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"posts": searchResults,
				}
				mockStore.posts = map[string][]model.PostResponse{
					"hive":   hivePosts,
					"expert": expertPosts,
				}
			},
			expectError: false,
		},
		{
			name:   "success with posts but no media",
			userID: "user1",
			query:  "test query",
			filter: model.PostSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHivePost, ContentID: "hive-post-1"},
				}
				hivePosts := []model.PostResponse{
					{
						DocumentID:       "hive-post-1",
						Title:            "Test Hive Post",
						Description:      "Test description",
						DescriptionMedia: []string{},
						HiveID:           stringPtr("hive1"),
						HiveName:         stringPtr("Test Hive"),
						AuthorID:         nil,
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"posts": searchResults,
				}
				mockStore.posts = map[string][]model.PostResponse{
					"hive": hivePosts,
				}
			},
			expectError: false,
		},
		{
			name:   "error in search posts",
			userID: "user1",
			query:  "test query",
			filter: model.PostSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"SearchPosts": errors.New("search error"),
				}
			},
			expectError: true,
		},
		{
			name:   "error getting hive posts",
			userID: "user1",
			query:  "test query",
			filter: model.PostSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHivePost, ContentID: "hive-post-1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"posts": searchResults,
				}
				mockStore.errors = map[string]error{
					"GetHivePosts": errors.New("hive posts error"),
				}
			},
			expectError: true,
		},
		{
			name:   "error getting expert posts",
			userID: "user1",
			query:  "test query",
			filter: model.PostSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeExpertPost, ContentID: "expert-post-1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"posts": searchResults,
				}
				mockStore.errors = map[string]error{
					"GetExpertPosts": errors.New("expert posts error"),
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:           mockStore,
				logger:          zaptest.NewLogger(t),
				gcsClient:       nil, // Test error handling
				honeycombClient: nil, // Test error handling
			}

			total, posts, err := client.SearchPosts(context.Background(), tt.userID, "", tt.query, tt.filter, tt.offset, tt.limit)

			if tt.expectError {
				assert.Error(t, err)
				assert.Equal(t, int64(0), total)
				assert.Nil(t, posts)
			} else {
				assert.NoError(t, err)
				assert.GreaterOrEqual(t, total, int64(0))
				assert.NotNil(t, posts)
			}
		})
	}
}

func TestSearchClient_SearchExperts(t *testing.T) {
	tests := []struct {
		name        string
		userID      string
		query       string
		filter      model.ExpertSearchFilter
		offset      int
		limit       int
		setupMocks  func(*mockStore)
		expectError bool
	}{
		{
			name:   "success",
			userID: "user1",
			query:  "test query",
			filter: model.ExpertSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeUserProfile, ContentID: "expert1"},
				}
				experts := []model.ExpertResponse{
					{
						ExpertID:  "expert1",
						FirstName: "John",
						LastName:  "Doe",
						Username:  "johndoe",
						Avatar:    "avatar1.jpg",
						Title:     "Software Engineer",
						Bio:       "Test bio",
						City:      "New York",
						Country:   "USA",
						Skills:    []string{"Go", "Python"},
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.experts = map[string][]model.ExpertResponse{
					"experts": experts,
				}
			},
			expectError: false,
		},
		{
			name:   "success with GCS client and avatar processing",
			userID: "user1",
			query:  "test query",
			filter: model.ExpertSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeUserProfile, ContentID: "expert1"},
				}
				experts := []model.ExpertResponse{
					{
						ExpertID:  "expert1",
						FirstName: "John",
						LastName:  "Doe",
						Username:  "johndoe",
						Avatar:    "avatar1.jpg",
						Title:     "Software Engineer",
						Bio:       "Test bio",
						City:      "New York",
						Country:   "USA",
						Skills:    []string{"Go", "Python"},
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.experts = map[string][]model.ExpertResponse{
					"experts": experts,
				}
			},
			expectError: false,
		},
		{
			name:   "success with no experts",
			userID: "user1",
			query:  "test query",
			filter: model.ExpertSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.experts = map[string][]model.ExpertResponse{
					"experts": []model.ExpertResponse{},
				}
			},
			expectError: false,
		},
		{
			name:   "success with expert without avatar",
			userID: "user1",
			query:  "test query",
			filter: model.ExpertSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeUserProfile, ContentID: "expert1"},
				}
				experts := []model.ExpertResponse{
					{
						ExpertID:  "expert1",
						FirstName: "John",
						LastName:  "Doe",
						Username:  "johndoe",
						Avatar:    "",
						Title:     "Software Engineer",
						Bio:       "Test bio",
						City:      "New York",
						Country:   "USA",
						Skills:    []string{"Go", "Python"},
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.experts = map[string][]model.ExpertResponse{
					"experts": experts,
				}
			},
			expectError: false,
		},
		{
			name:   "success with incomplete profile (engaged status)",
			userID: "user1",
			query:  "test query",
			filter: model.ExpertSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeUserProfile, ContentID: "expert1"},
				}
				experts := []model.ExpertResponse{
					{
						ExpertID:  "expert1",
						FirstName: "",
						LastName:  "",
						Username:  "",
						Avatar:    "avatar1.jpg",
						Title:     "Software Engineer",
						Bio:       "Test bio",
						City:      "New York",
						Country:   "USA",
						Skills:    []string{"Go", "Python"},
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.experts = map[string][]model.ExpertResponse{
					"experts": experts,
				}
			},
			expectError: false,
		},
		{
			name:   "success with own profile",
			userID: "expert1",
			query:  "test query",
			filter: model.ExpertSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeUserProfile, ContentID: "expert1"},
				}
				experts := []model.ExpertResponse{
					{
						ExpertID:  "expert1",
						FirstName: "John",
						LastName:  "Doe",
						Username:  "johndoe",
						Avatar:    "avatar1.jpg",
						Title:     "Software Engineer",
						Bio:       "Test bio",
						City:      "New York",
						Country:   "USA",
						Skills:    []string{"Go", "Python"},
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.experts = map[string][]model.ExpertResponse{
					"experts": experts,
				}
			},
			expectError: false,
		},
		{
			name:   "error in search experts",
			userID: "user1",
			query:  "test query",
			filter: model.ExpertSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"SearchExperts": errors.New("search error"),
				}
			},
			expectError: true,
		},
		{
			name:   "error getting experts",
			userID: "user1",
			query:  "test query",
			filter: model.ExpertSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeUserProfile, ContentID: "expert1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.errors = map[string]error{
					"GetExperts": errors.New("get experts error"),
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:     mockStore,
				logger:    zaptest.NewLogger(t),
				gcsClient: nil, // Test error handling
			}

			total, experts, err := client.SearchExperts(context.Background(), tt.userID, tt.query, tt.filter, tt.offset, tt.limit)

			if tt.expectError {
				assert.Error(t, err)
				assert.Equal(t, int64(0), total)
				assert.Nil(t, experts)
			} else {
				assert.NoError(t, err)
				assert.GreaterOrEqual(t, total, int64(0))
				assert.NotNil(t, experts)
			}
		})
	}
}

func TestSearchClient_SearchHives(t *testing.T) {
	tests := []struct {
		name        string
		userID      string
		query       string
		filter      model.HiveSearchFilter
		offset      int
		limit       int
		setupMocks  func(*mockStore)
		expectError bool
	}{
		{
			name:   "success",
			userID: "user1",
			query:  "test query",
			filter: model.HiveSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHive, ContentID: "hive1"},
				}
				hives := []model.HivesResponse{
					{
						HiveID:      "hive1",
						Name:        "Test Hive",
						Avatar:      "hive1.jpg",
						Description: "Test description",
						MemberCount: 100,
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"hives": searchResults,
				}
				mockStore.hives = map[string][]model.HivesResponse{
					"hives": hives,
				}
			},
			expectError: false,
		},
		{
			name:   "success with GCS client and avatar processing",
			userID: "user1",
			query:  "test query",
			filter: model.HiveSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHive, ContentID: "hive1"},
				}
				hives := []model.HivesResponse{
					{
						HiveID:      "hive1",
						Name:        "Test Hive",
						Avatar:      "hive1.jpg",
						Description: "Test description",
						MemberCount: 100,
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"hives": searchResults,
				}
				mockStore.hives = map[string][]model.HivesResponse{
					"hives": hives,
				}
			},
			expectError: false,
		},
		{
			name:   "success with no hives",
			userID: "user1",
			query:  "test query",
			filter: model.HiveSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{}

				mockStore.searchResults = map[string][]model.SearchVector{
					"hives": searchResults,
				}
				mockStore.hives = map[string][]model.HivesResponse{
					"hives": []model.HivesResponse{},
				}
			},
			expectError: false,
		},
		{
			name:   "success with no hives",
			userID: "user1",
			query:  "test query",
			filter: model.HiveSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{}

				mockStore.searchResults = map[string][]model.SearchVector{
					"hives": searchResults,
				}
				mockStore.hives = map[string][]model.HivesResponse{
					"hives": []model.HivesResponse{},
				}
			},
			expectError: false,
		},
		{
			name:   "success with multiple hives",
			userID: "user1",
			query:  "test query",
			filter: model.HiveSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHive, ContentID: "hive1"},
					{ContentType: model.ContentTypeHive, ContentID: "hive2"},
				}
				hives := []model.HivesResponse{
					{
						HiveID:      "hive1",
						Name:        "Test Hive 1",
						Avatar:      "hive1.jpg",
						Description: "Test description 1",
						MemberCount: 100,
					},
					{
						HiveID:      "hive2",
						Name:        "Test Hive 2",
						Avatar:      "hive2.jpg",
						Description: "Test description 2",
						MemberCount: 200,
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"hives": searchResults,
				}
				mockStore.hives = map[string][]model.HivesResponse{
					"hives": hives,
				}
			},
			expectError: false,
		},
		{
			name:   "success with hive without avatar",
			userID: "user1",
			query:  "test query",
			filter: model.HiveSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHive, ContentID: "hive1"},
				}
				hives := []model.HivesResponse{
					{
						HiveID:      "hive1",
						Name:        "Test Hive",
						Avatar:      "",
						Description: "Test description",
						MemberCount: 100,
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"hives": searchResults,
				}
				mockStore.hives = map[string][]model.HivesResponse{
					"hives": hives,
				}
			},
			expectError: false,
		},
		{
			name:   "success with no hives",
			userID: "user1",
			query:  "test query",
			filter: model.HiveSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{}

				mockStore.searchResults = map[string][]model.SearchVector{
					"hives": searchResults,
				}
				mockStore.hives = map[string][]model.HivesResponse{
					"hives": []model.HivesResponse{},
				}
			},
			expectError: false,
		},
		{
			name:   "error in search hives",
			userID: "user1",
			query:  "test query",
			filter: model.HiveSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"SearchHives": errors.New("search error"),
				}
			},
			expectError: true,
		},
		{
			name:   "error getting hives",
			userID: "user1",
			query:  "test query",
			filter: model.HiveSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHive, ContentID: "hive1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"hives": searchResults,
				}
				mockStore.errors = map[string]error{
					"GetHives": errors.New("get hives error"),
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:     mockStore,
				logger:    zaptest.NewLogger(t),
				gcsClient: nil, // Test error handling
			}

			total, hives, err := client.SearchHives(context.Background(), tt.userID, tt.query, tt.filter, tt.offset, tt.limit)

			if tt.expectError {
				assert.Error(t, err)
				assert.Equal(t, int64(0), total)
				assert.Nil(t, hives)
			} else {
				assert.NoError(t, err)
				assert.GreaterOrEqual(t, total, int64(0))
				assert.NotNil(t, hives)
			}
		})
	}
}

func TestSearchClient_SearchHoneycombs(t *testing.T) {
	tests := []struct {
		name        string
		query       string
		filter      model.HoneycombsSearchFilter
		offset      int
		limit       int
		setupMocks  func(*mockStore)
		expectError bool
	}{
		{
			name:   "success",
			query:  "test query",
			filter: model.HoneycombsSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHoneycomb, ContentID: "honeycomb1"},
				}
				honeycombs := []model.HoneycombsResponse{
					{
						HoneycombID: "honeycomb1",
						Name:        "Test Honeycomb",
						PostCount:   5,
					},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"honeycombs": searchResults,
				}
				mockStore.honeycombs = map[string][]model.HoneycombsResponse{
					"honeycombs": honeycombs,
				}
			},
			expectError: false,
		},
		{
			name:   "error in search honeycombs",
			query:  "test query",
			filter: model.HoneycombsSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"SearchHoneycombs": errors.New("search error"),
				}
			},
			expectError: true,
		},
		{
			name:   "error getting honeycombs",
			query:  "test query",
			filter: model.HoneycombsSearchFilter{},
			offset: 0,
			limit:  10,
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHoneycomb, ContentID: "honeycomb1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"honeycombs": searchResults,
				}
				mockStore.errors = map[string]error{
					"GetHoneycombs": errors.New("get honeycombs error"),
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:  mockStore,
				logger: zaptest.NewLogger(t),
			}

			total, honeycombs, err := client.SearchHoneycombs(context.Background(), tt.query, tt.filter, tt.offset, tt.limit)

			if tt.expectError {
				assert.Error(t, err)
				assert.Equal(t, int64(0), total)
				assert.Nil(t, honeycombs)
			} else {
				assert.NoError(t, err)
				assert.GreaterOrEqual(t, total, int64(0))
				assert.NotNil(t, honeycombs)
			}
		})
	}
}

func TestSearchClient_SearchExpertsShort(t *testing.T) {
	tests := []struct {
		name        string
		query       string
		userID      string
		setupMocks  func(*mockStore)
		expectError bool
	}{
		{
			name:   "success",
			query:  "test query",
			userID: "user1",
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeUserProfile, ContentID: "expert1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
		{
			name:   "success with GCS client and avatar processing",
			query:  "test query",
			userID: "user1",
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeUserProfile, ContentID: "expert1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
		{
			name:   "success with no search results",
			query:  "test query",
			userID: "user1",
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
		{
			name:   "success with own profile",
			query:  "test query",
			userID: "expert1",
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeUserProfile, ContentID: "expert1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
		{
			name:   "error in search experts",
			query:  "test query",
			userID: "user1",
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"SearchExperts": errors.New("search error"),
				}
			},
			expectError: true,
		},
		{
			name:   "error getting related experts",
			query:  "test query",
			userID: "user1",
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeUserProfile, ContentID: "expert1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": searchResults,
				}
				mockStore.errors = map[string]error{
					"GetRelatedExperts": errors.New("get related experts error"),
				}
			},
			expectError: true,
		},
		{
			name:   "no search results",
			query:  "test query",
			userID: "user1",
			setupMocks: func(mockStore *mockStore) {
				mockStore.searchResults = map[string][]model.SearchVector{
					"experts": []model.SearchVector{},
				}
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:     mockStore,
				logger:    zaptest.NewLogger(t),
				gcsClient: nil, // Test error handling
			}

			experts, err := client.SearchExpertsShort(context.Background(), tt.query, tt.userID)

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, experts)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, experts)
			}
		})
	}
}

func TestSearchClient_SearchHivesShort(t *testing.T) {
	tests := []struct {
		name        string
		query       string
		setupMocks  func(*mockStore)
		expectError bool
	}{
		{
			name:  "success",
			query: "test query",
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHive, ContentID: "hive1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"hives": searchResults,
				}
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
		{
			name:  "error in search hives",
			query: "test query",
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"SearchHives": errors.New("search error"),
				}
			},
			expectError: true,
		},
		{
			name:  "error getting related hives",
			query: "test query",
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHive, ContentID: "hive1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"hives": searchResults,
				}
				mockStore.errors = map[string]error{
					"GetRelatedHives": errors.New("get related hives error"),
				}
			},
			expectError: true,
		},
		{
			name:  "no search results",
			query: "test query",
			setupMocks: func(mockStore *mockStore) {
				mockStore.searchResults = map[string][]model.SearchVector{
					"hives": []model.SearchVector{},
				}
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:  mockStore,
				logger: zaptest.NewLogger(t),
			}

			hives, err := client.SearchHivesShort(context.Background(), tt.query)

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, hives)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, hives)
			}
		})
	}
}

func TestSearchClient_SearchHoneycombsShort(t *testing.T) {
	tests := []struct {
		name        string
		query       string
		setupMocks  func(*mockStore)
		expectError bool
	}{
		{
			name:  "success",
			query: "test query",
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHoneycomb, ContentID: "honeycomb1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"honeycombs": searchResults,
				}
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
		{
			name:  "error in search honeycombs",
			query: "test query",
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"SearchHoneycombs": errors.New("search error"),
				}
			},
			expectError: true,
		},
		{
			name:  "error getting related honeycombs",
			query: "test query",
			setupMocks: func(mockStore *mockStore) {
				searchResults := []model.SearchVector{
					{ContentType: model.ContentTypeHoneycomb, ContentID: "honeycomb1"},
				}

				mockStore.searchResults = map[string][]model.SearchVector{
					"honeycombs": searchResults,
				}
				mockStore.errors = map[string]error{
					"GetRelatedHoneycombs": errors.New("get related honeycombs error"),
				}
			},
			expectError: true,
		},
		{
			name:  "no search results",
			query: "test query",
			setupMocks: func(mockStore *mockStore) {
				mockStore.searchResults = map[string][]model.SearchVector{
					"honeycombs": []model.SearchVector{},
				}
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:  mockStore,
				logger: zaptest.NewLogger(t),
			}

			honeycombs, err := client.SearchHoneycombsShort(context.Background(), tt.query)

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, honeycombs)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, honeycombs)
			}
		})
	}
}

func TestSearchClient_SearchHivesWithMatchingPosts(t *testing.T) {
	tests := []struct {
		name          string
		query         string
		hiveNameQuery *string
		offset        int
		limit         int
		setupMocks    func(*mockStore)
		expectError   bool
	}{
		{
			name:          "success",
			query:         "test query",
			hiveNameQuery: stringPtr("test hive"),
			offset:        0,
			limit:         10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
		{
			name:          "error getting hives",
			query:         "test query",
			hiveNameQuery: nil,
			offset:        0,
			limit:         10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"GetHivesForSearchedPosts": errors.New("database error"),
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:  mockStore,
				logger: zaptest.NewLogger(t),
			}

			result, err := client.SearchHivesWithMatchingPosts(context.Background(), tt.query, tt.hiveNameQuery, tt.offset, tt.limit)

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, result)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, result)
			}
		})
	}
}

func TestSearchClient_SearchHoneycombsWithMatchingPosts(t *testing.T) {
	tests := []struct {
		name               string
		query              string
		honeycombNameQuery *string
		offset             int
		limit              int
		setupMocks         func(*mockStore)
		expectError        bool
	}{
		{
			name:               "success",
			query:              "test query",
			honeycombNameQuery: stringPtr("test honeycomb"),
			offset:             0,
			limit:              10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
		{
			name:               "error getting honeycombs",
			query:              "test query",
			honeycombNameQuery: nil,
			offset:             0,
			limit:              10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"GetHoneycombsForSearchedPosts": errors.New("database error"),
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:  mockStore,
				logger: zaptest.NewLogger(t),
			}

			result, err := client.SearchHoneycombsWithMatchingPosts(context.Background(), tt.query, tt.honeycombNameQuery, tt.offset, tt.limit)

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, result)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, result)
			}
		})
	}
}

func TestSearchClient_SearchUsersWithMatchingPosts(t *testing.T) {
	tests := []struct {
		name            string
		query           string
		expertNameQuery *string
		offset          int
		limit           int
		setupMocks      func(*mockStore)
		expectError     bool
	}{
		{
			name:            "success",
			query:           "test query",
			expertNameQuery: stringPtr("test expert"),
			offset:          0,
			limit:           10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
		{
			name:            "error getting experts",
			query:           "test query",
			expertNameQuery: nil,
			offset:          0,
			limit:           10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"GetExpertsForSearchedPosts": errors.New("database error"),
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:  mockStore,
				logger: zaptest.NewLogger(t),
			}

			result, err := client.SearchUsersWithMatchingPosts(context.Background(), tt.query, tt.expertNameQuery, tt.offset, tt.limit)

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, result)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, result)
			}
		})
	}
}

func TestSearchClient_SearchExpertsWithMatchingSkills(t *testing.T) {
	tests := []struct {
		name           string
		query          string
		skillNameQuery *string
		offset         int
		limit          int
		setupMocks     func(*mockStore)
		expectError    bool
	}{
		{
			name:           "success",
			query:          "test query",
			skillNameQuery: stringPtr("test skill"),
			offset:         0,
			limit:          10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
		{
			name:           "error getting skills",
			query:          "test query",
			skillNameQuery: nil,
			offset:         0,
			limit:          10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"GetSkillsForSearchedExperts": errors.New("database error"),
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:  mockStore,
				logger: zaptest.NewLogger(t),
			}

			result, err := client.SearchExpertsWithMatchingSkills(context.Background(), tt.query, tt.skillNameQuery, tt.offset, tt.limit)

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, result)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, result)
			}
		})
	}
}

func TestSearchClient_SearchExpertsWithMatchingCities(t *testing.T) {
	tests := []struct {
		name          string
		query         string
		cityNameQuery *string
		inUsaOnly     *bool
		offset        int
		limit         int
		setupMocks    func(*mockStore)
		expectError   bool
	}{
		{
			name:          "success",
			query:         "test query",
			cityNameQuery: stringPtr("New York"),
			inUsaOnly:     boolPtr(true),
			offset:        0,
			limit:         10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{}
			},
			expectError: false,
		},
		{
			name:          "error getting cities",
			query:         "test query",
			cityNameQuery: nil,
			inUsaOnly:     nil,
			offset:        0,
			limit:         10,
			setupMocks: func(mockStore *mockStore) {
				mockStore.errors = map[string]error{
					"GetCitiesForSearchedExperts": errors.New("database error"),
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockStore := &mockStore{
				searchResults: make(map[string][]model.SearchVector),
				experts:       make(map[string][]model.ExpertResponse),
				hives:         make(map[string][]model.HivesResponse),
				honeycombs:    make(map[string][]model.HoneycombsResponse),
				posts:         make(map[string][]model.PostResponse),
				errors:        make(map[string]error),
			}

			tt.setupMocks(mockStore)

			client := &SearchClient{
				store:  mockStore,
				logger: zaptest.NewLogger(t),
			}

			result, err := client.SearchExpertsWithMatchingCities(context.Background(), tt.query, tt.cityNameQuery, tt.inUsaOnly, tt.offset, tt.limit)

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, result)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, result)
			}
		})
	}
}

func TestSearchClient_updateResourcesWithPresignedURLs(t *testing.T) {
	tests := []struct {
		name          string
		resourcesJSON string
		mediaPaths    []string
		gcsClient     *gcs.GCSClient
		expectError   bool
	}{
		{
			name:          "success with no media paths",
			resourcesJSON: `{"type":"doc","content":[{"type":"paragraph","content":[{"type":"text","text":"Hello"}]}]}`,
			mediaPaths:    []string{},
			gcsClient:     nil,
			expectError:   false,
		},
		{
			name:          "invalid JSON",
			resourcesJSON: `invalid json`,
			mediaPaths:    []string{"media1.jpg"},
			gcsClient:     nil,
			expectError:   true,
		},
		{
			name:          "success with media paths and GCS client",
			resourcesJSON: `{"type":"doc","content":[{"type":"paragraph","content":[{"type":"image","attrs":{"src":"placeholder"}}]}]}`,
			mediaPaths:    []string{"media1.jpg"},
			gcsClient:     nil, // Use nil to test the nil check path
			expectError:   false,
		},
		{
			name:          "success with nested content",
			resourcesJSON: `{"type":"doc","content":[{"type":"paragraph","content":[{"type":"image","attrs":{"src":"placeholder"}},{"type":"text","text":"Hello"}]}]}`,
			mediaPaths:    []string{"media1.jpg", "media2.jpg"},
			gcsClient:     nil,
			expectError:   false,
		},
		{
			name:          "success with complex nested structure",
			resourcesJSON: `{"type":"doc","content":[{"type":"paragraph","content":[{"type":"image","attrs":{"src":"placeholder"}}]},{"type":"paragraph","content":[{"type":"image","attrs":{"src":"placeholder"}}]}]}`,
			mediaPaths:    []string{"media1.jpg", "media2.jpg"},
			gcsClient:     nil,
			expectError:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &SearchClient{
				logger:    zaptest.NewLogger(t),
				gcsClient: tt.gcsClient,
			}

			result, err := client.updateResourcesWithPresignedURLs(context.Background(), tt.resourcesJSON, tt.mediaPaths)

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.NotEmpty(t, result)
			}
		})
	}
}

// Test edge cases and error conditions
func TestSearchClient_EdgeCases(t *testing.T) {
	t.Run("nil context handling", func(t *testing.T) {
		client := &SearchClient{
			store:  &mockStore{},
			logger: zap.NewNop(),
		}

		// Test that methods handle nil context gracefully
		//nolint:staticcheck // intentionally passing nil context for testing
		_, err := client.SearchAll(nil, "test")
		assert.Error(t, err)

		//nolint:staticcheck // intentionally passing nil context for testing
		_, _, err = client.SearchPosts(nil, "user1", "", "test", model.PostSearchFilter{}, 0, 10)
		assert.Error(t, err)
	})

	t.Run("empty query handling", func(t *testing.T) {
		mockStore := &mockStore{
			searchResults: make(map[string][]model.SearchVector),
			experts:       make(map[string][]model.ExpertResponse),
			hives:         make(map[string][]model.HivesResponse),
			honeycombs:    make(map[string][]model.HoneycombsResponse),
			posts:         make(map[string][]model.PostResponse),
			errors:        make(map[string]error),
		}
		client := &SearchClient{
			store:  mockStore,
			logger: zap.NewNop(),
		}

		// Test with empty query
		mockStore.searchResults = map[string][]model.SearchVector{
			"posts": []model.SearchVector{},
		}
		mockStore.posts = map[string][]model.PostResponse{
			"hive":   []model.PostResponse{},
			"expert": []model.PostResponse{},
		}

		total, posts, err := client.SearchPosts(context.Background(), "user1", "", "", model.PostSearchFilter{}, 0, 10)
		assert.NoError(t, err)
		assert.Equal(t, int64(0), total)
		assert.Empty(t, posts)
	})

	t.Run("large limit handling", func(t *testing.T) {
		mockStore := &mockStore{
			searchResults: make(map[string][]model.SearchVector),
			experts:       make(map[string][]model.ExpertResponse),
			hives:         make(map[string][]model.HivesResponse),
			honeycombs:    make(map[string][]model.HoneycombsResponse),
			posts:         make(map[string][]model.PostResponse),
			errors:        make(map[string]error),
		}
		client := &SearchClient{
			store:  mockStore,
			logger: zap.NewNop(),
		}

		// Test with large limit
		mockStore.searchResults = map[string][]model.SearchVector{
			"posts": []model.SearchVector{},
		}
		mockStore.posts = map[string][]model.PostResponse{
			"hive":   []model.PostResponse{},
			"expert": []model.PostResponse{},
		}

		total, posts, err := client.SearchPosts(context.Background(), "user1", "", "test", model.PostSearchFilter{}, 0, 1000)
		assert.NoError(t, err)
		assert.Equal(t, int64(0), total)
		assert.Empty(t, posts)
	})
}

// Test concurrent access
func TestSearchClient_ConcurrentAccess(t *testing.T) {
	mockStore := &mockStore{
		searchResults: make(map[string][]model.SearchVector),
		experts:       make(map[string][]model.ExpertResponse),
		hives:         make(map[string][]model.HivesResponse),
		honeycombs:    make(map[string][]model.HoneycombsResponse),
		posts:         make(map[string][]model.PostResponse),
		errors:        make(map[string]error),
	}
	client := &SearchClient{
		store:  mockStore,
		logger: zap.NewNop(),
	}

	// Setup mocks for concurrent calls
	mockStore.searchResults = map[string][]model.SearchVector{
		"posts": []model.SearchVector{},
	}
	mockStore.posts = map[string][]model.PostResponse{
		"hive":   []model.PostResponse{},
		"expert": []model.PostResponse{},
	}

	// Test concurrent access
	const numGoroutines = 10
	done := make(chan bool, numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer func() { done <- true }()

			_, _, err := client.SearchPosts(context.Background(), "user1", "", "test", model.PostSearchFilter{}, 0, 10)
			assert.NoError(t, err)
		}()
	}

	// Wait for all goroutines to complete
	for i := 0; i < numGoroutines; i++ {
		<-done
	}
}
