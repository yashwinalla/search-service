package search

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"firebase.google.com/go/auth"
	"github.com/hivemindd/kit/gcs"
	"github.com/hivemindd/kit/queue"
	"github.com/hivemindd/search-service/config"
	"github.com/hivemindd/search-service/internal/model"
	"go.uber.org/zap"

	honeycombModel "github.com/hivemindd/kit/honeycomb/model"
	honeycombService "github.com/hivemindd/kit/honeycomb/service"
)

type SearchClient struct {
	store           AggregateStoreTx
	logger          *zap.Logger
	gcsClient       *gcs.GCSClient
	honeycombClient honeycombService.HoneycombClientAPI
	config          *config.Config
	authClient      *auth.Client
	q               *queue.RabbitQueue
}

func NewSearchService(
	store AggregateStoreTx,
	logger *zap.Logger,
	gcsClient *gcs.GCSClient,
	honeycombClient honeycombService.HoneycombClientAPI,
	config *config.Config,
	authClient *auth.Client,
	q *queue.RabbitQueue,
) *SearchClient {
	return &SearchClient{
		store:           store,
		logger:          logger,
		gcsClient:       gcsClient,
		honeycombClient: honeycombClient,
		config:          config,
		authClient:      authClient,
		q:               q,
	}
}

const HIVE_POST_ASSOCIATION = "hive_post"
const EXPERT_POST_ASSOCIATION = "expert_post"

// GetStore returns the store interface for external access
func (n *SearchClient) GetStore() AggregateStoreTx {
	return n.store
}

// SaveSearchVector saves a search vector using the store
func (n *SearchClient) SaveSearchVector(ctx context.Context, vector *model.SearchVector) error {
	if n.store == nil {
		return fmt.Errorf("search store is nil")
	}

	if vector == nil {
		return fmt.Errorf("search vector is nil")
	}

	_, err := n.store.CreateOrUpdateSearchVector(ctx, vector)
	return err
}

func (n *SearchClient) SearchAll(ctx context.Context, query string) (*model.SearchResultConsolidated, error) {
	var searchResults []model.SearchVector
	var expertIDs []string
	var hiveIDs []string
	var honeycombIDs []string
	var err error

	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}

	// experts
	_, searchResults, err = n.store.SearchExperts(ctx, query, model.ExpertSearchFilter{}, 0, 2)
	if err != nil {
		return nil, err
	}

	for _, r := range searchResults {
		expertIDs = append(expertIDs, r.ContentID)
	}

	experts, err := n.store.GetExpertsShortProfile(ctx, expertIDs)
	if err != nil {
		return nil, err
	}

	for i := range experts {
		if experts[i].Avatar != "" && n.gcsClient != nil {
			url, err := n.gcsClient.GetPresignedURL(ctx, experts[i].Avatar, 30*time.Minute)
			if err != nil {
				n.logger.Warn("failed to get presigned url for expert avatar", zap.Error(err), zap.String("avatarPath", experts[i].Avatar))
			} else {
				experts[i].Avatar = url
			}
		}
	}

	// hives
	_, searchResults, err = n.store.SearchHives(ctx, query, model.HiveSearchFilter{}, 0, 2)
	if err != nil {
		return nil, err
	}

	for _, r := range searchResults {
		hiveIDs = append(hiveIDs, r.ContentID)
	}

	hives, err := n.store.GetHivesShortProfile(ctx, hiveIDs)
	if err != nil {
		return nil, err
	}

	for i := range hives {
		if hives[i].Avatar != "" && n.gcsClient != nil {
			url, err := n.gcsClient.GetPresignedURL(ctx, hives[i].Avatar, 30*time.Minute)
			if err != nil {
				n.logger.Warn("failed to get presigned url for hive avatar", zap.Error(err), zap.String("avatarPath", hives[i].Avatar))
			} else {
				hives[i].Avatar = url
			}
		}
	}

	// honeycombs
	_, searchResults, err = n.store.SearchHoneycombs(ctx, query, model.HoneycombsSearchFilter{}, 0, 2)
	if err != nil {
		return nil, err
	}

	for _, r := range searchResults {
		honeycombIDs = append(honeycombIDs, r.ContentID)
	}

	honeycombs, err := n.store.GetHoneycombsShortProfile(ctx, honeycombIDs)
	if err != nil {
		return nil, err
	}

	return &model.SearchResultConsolidated{
		Experts:    experts,
		Hives:      hives,
		Honeycombs: honeycombs,
	}, nil
}

func (n *SearchClient) SearchPosts(ctx context.Context, userID string, onboardingStatus string, query string, filter model.PostSearchFilter, offset int, limit int) (int64, []model.PostResponse, error) {
	if ctx == nil {
		return 0, nil, fmt.Errorf("context is nil")
	}

	var totalSearchResultCount int64
	var searchResults []model.SearchVector
	var hivePostIDs, expertPostIDs []string
	var hivePosts, expertPosts []model.PostResponse
	var err error

	totalSearchResultCount, searchResults, err = n.store.SearchPosts(ctx, query, filter, offset, limit)
	if err != nil {
		return 0, nil, err
	}

	for _, r := range searchResults {
		switch r.ContentType {
		case model.ContentTypeHivePost:
			hivePostIDs = append(hivePostIDs, r.ContentID)
		case model.ContentTypeExpertPost:
			expertPostIDs = append(expertPostIDs, r.ContentID)
		}
	}

	// hive posts
	if len(hivePostIDs) > 0 {
		hivePosts, err = n.store.GetHivePosts(ctx, userID, onboardingStatus, hivePostIDs)
		if err != nil {
			return 0, nil, err
		}

		for i := range hivePosts {
			hivePosts[i].PostType = model.HivePost

			if len(hivePosts[i].DescriptionMedia) > 0 {
				updated, _ := n.updateResourcesWithPresignedURLs(ctx, hivePosts[i].Description, hivePosts[i].DescriptionMedia)
				hivePosts[i].Description = updated
			}

			if userID != "" && hivePosts[i].AuthorID != nil && *hivePosts[i].AuthorID == userID {
				hivePosts[i].IsCreator = true
			}

			if n.honeycombClient != nil {
				honeycombs, err := n.honeycombClient.GetAssociatedHoneycombs(ctx, HIVE_POST_ASSOCIATION, hivePosts[i].DocumentID)
				if err != nil {
					n.logger.Error("failed to get hive post honeycombs", zap.Error(err))
					honeycombs = []honeycombModel.Honeycomb{}
				}
				hivePosts[i].HoneyCombs = honeycombs
			} else {
				hivePosts[i].HoneyCombs = []honeycombModel.Honeycomb{}
			}
		}
	}

	// expert posts
	if len(expertPostIDs) > 0 {
		expertPosts, err = n.store.GetExpertPosts(ctx, userID, onboardingStatus, expertPostIDs)
		if err != nil {
			return 0, nil, err
		}

		for i := range expertPosts {
			expertPosts[i].PostType = model.ExpertPost

			if len(expertPosts[i].DescriptionMedia) > 0 {
				updated, _ := n.updateResourcesWithPresignedURLs(ctx, expertPosts[i].Description, expertPosts[i].DescriptionMedia)
				expertPosts[i].Description = updated
			}

			if userID != "" && expertPosts[i].AuthorID != nil && *expertPosts[i].AuthorID == userID {
				expertPosts[i].IsCreator = true
			}

			if n.honeycombClient != nil {
				honeycombs, err := n.honeycombClient.GetAssociatedHoneycombs(ctx, EXPERT_POST_ASSOCIATION, expertPosts[i].DocumentID)
				if err != nil {
					n.logger.Error("failed to get expert post honeycombs", zap.Error(err))
					honeycombs = []honeycombModel.Honeycomb{}
				}
				expertPosts[i].HoneyCombs = honeycombs
			} else {
				expertPosts[i].HoneyCombs = []honeycombModel.Honeycomb{}
			}

			if expertPosts[i].AuthorID != nil && expertPosts[i].Author != nil && n.gcsClient != nil {
				expertPosts[i].Author.Avatar, err = n.gcsClient.GetPresignedURL(ctx, expertPosts[i].Author.Avatar, 24*time.Hour)
				if err != nil {
					n.logger.Warn("failed to get presigned url for expert avatar", zap.Error(err), zap.String("avatarPath", expertPosts[i].Author.Avatar))
					// Don't return error, just keep original avatar path
				}
			}
		}
	}

	postsMap := make(map[string]model.PostResponse)

	for _, p := range hivePosts {
		postsMap[p.DocumentID] = p
	}
	for _, p := range expertPosts {
		postsMap[p.DocumentID] = p
	}

	orderedPosts := make([]model.PostResponse, 0, len(searchResults))

	for _, r := range searchResults {
		if post, ok := postsMap[r.ContentID]; ok {
			orderedPosts = append(orderedPosts, post)
		}
	}

	return totalSearchResultCount, orderedPosts, nil
}

func (n *SearchClient) SearchExperts(ctx context.Context, userID string, query string, filter model.ExpertSearchFilter, offset int, limit int) (int64, []model.ExpertResponse, error) {
	var totalSearchResultCount int64
	var searchResults []model.SearchVector
	var expertIDs []string
	var experts []model.ExpertResponse
	var err error

	totalSearchResultCount, searchResults, err = n.store.SearchExperts(ctx, query, filter, offset, limit)
	if err != nil {
		return 0, nil, err
	}

	for _, r := range searchResults {
		expertIDs = append(expertIDs, r.ContentID)
	}

	experts, err = n.store.GetExperts(ctx, userID, expertIDs)
	if err != nil {
		return 0, nil, err
	}

	for i := range experts {
		experts[i].IsOwnProfile = experts[i].ExpertID == userID
		if experts[i].FirstName == "" || experts[i].LastName == "" || experts[i].Username == "" {
			experts[i].OnboardingStatus = "engaged"
		} else {
			experts[i].OnboardingStatus = "verified"
		}
		if experts[i].Avatar != "" && n.gcsClient != nil {
			url, err := n.gcsClient.GetPresignedURL(ctx, experts[i].Avatar, 30*time.Minute)
			if err != nil {
				n.logger.Warn("failed to get presigned url", zap.Error(err), zap.String("avatarPath", experts[i].Avatar))
			} else {
				experts[i].Avatar = url
			}
		}
	}

	expertsMap := make(map[string]model.ExpertResponse)

	for _, p := range experts {
		expertsMap[p.ExpertID] = p
	}

	orderedExperts := make([]model.ExpertResponse, 0, len(searchResults))

	for _, r := range searchResults {
		if expert, ok := expertsMap[r.ContentID]; ok {
			orderedExperts = append(orderedExperts, expert)
		}
	}

	return totalSearchResultCount, orderedExperts, nil
}

func (n *SearchClient) SearchHives(ctx context.Context, userID string, query string, filter model.HiveSearchFilter, offset int, limit int) (int64, []model.HivesResponse, error) {
	var totalSearchResultCount int64
	var searchResults []model.SearchVector
	var hiveIDs []string
	var hives []model.HivesResponse
	var err error

	totalSearchResultCount, searchResults, err = n.store.SearchHives(ctx, query, filter, offset, limit)
	if err != nil {
		return 0, nil, err
	}

	for _, r := range searchResults {
		hiveIDs = append(hiveIDs, r.ContentID)
	}

	if len(hiveIDs) > 0 {
		hives, err = n.store.GetHives(ctx, userID, hiveIDs)
		if err != nil {
			return 0, nil, err
		}

		for i := range hives {
			if hives[i].Avatar != "" && n.gcsClient != nil {
				url, err := n.gcsClient.GetPresignedURL(ctx, hives[i].Avatar, 24*time.Hour)
				if err != nil {
					n.logger.Warn("failed to get presigned url", zap.Error(err), zap.String("avatarPath", hives[i].Avatar))
				} else {
					hives[i].Avatar = url
				}
			}
		}
	}

	hivesMap := make(map[string]model.HivesResponse)

	for _, h := range hives {
		hivesMap[h.HiveID] = h
	}

	orderedHives := make([]model.HivesResponse, 0, len(searchResults))

	for _, r := range searchResults {
		if hives, ok := hivesMap[r.ContentID]; ok {
			orderedHives = append(orderedHives, hives)
		}
	}

	return totalSearchResultCount, orderedHives, nil
}

func (n *SearchClient) SearchHoneycombs(ctx context.Context, query string, filter model.HoneycombsSearchFilter, offset int, limit int) (int64, []model.HoneycombsResponse, error) {
	var totalSearchResultCount int64
	var searchResults []model.SearchVector
	var honeycombIDs []string
	var honeycombs []model.HoneycombsResponse
	var err error

	totalSearchResultCount, searchResults, err = n.store.SearchHoneycombs(ctx, query, filter, offset, limit)
	if err != nil {
		return 0, nil, err
	}

	for _, r := range searchResults {
		honeycombIDs = append(honeycombIDs, r.ContentID)
	}

	if len(honeycombIDs) > 0 {
		honeycombs, err = n.store.GetHoneycombs(ctx, honeycombIDs)
		if err != nil {
			return 0, nil, err
		}
	}

	honeycombsMap := make(map[string]model.HoneycombsResponse)

	for _, h := range honeycombs {
		honeycombsMap[h.HoneycombID] = h
	}

	orderedHoneycombs := make([]model.HoneycombsResponse, 0, len(searchResults))

	for _, r := range searchResults {
		if honeycombs, ok := honeycombsMap[r.ContentID]; ok {
			orderedHoneycombs = append(orderedHoneycombs, honeycombs)
		}
	}

	return totalSearchResultCount, orderedHoneycombs, nil
}

func (n *SearchClient) SearchExpertsShort(ctx context.Context, query, userID string) ([]model.RelatedExpertResponse, error) {
	_, searchResults, err := n.store.SearchExperts(ctx, query, model.ExpertSearchFilter{}, 0, 2)
	if err != nil {
		return nil, err
	}

	// Extract hive IDs from search results
	var expertIDs []string
	for _, result := range searchResults {
		expertIDs = append(expertIDs, result.ContentID)
	}

	// If no search results, return empty
	if len(expertIDs) == 0 {
		return []model.RelatedExpertResponse{}, nil
	}

	//TODO: optimize later to only return search results in 1 query
	experts, err := n.store.GetRelatedExperts(ctx, userID)
	if err != nil {
		return nil, err
	}

	// Process presigned URLs for expert avatars
	for i := range experts {
		experts[i].IsOwnProfile = experts[i].ExpertID == userID
		if experts[i].Avatar != "" && n.gcsClient != nil {
			url, err := n.gcsClient.GetPresignedURL(ctx, experts[i].Avatar, 30*time.Minute)
			if err != nil {
				n.logger.Warn("failed to get presigned url for expert avatar", zap.Error(err), zap.String("avatarPath", experts[i].Avatar))
				// Keep original path if presigned URL generation fails
			} else {
				experts[i].Avatar = url
			}
		}
	}
	return experts, nil
}

func (n *SearchClient) SearchHivesShort(ctx context.Context, query string) ([]model.RelatedHivesResponse, error) {
	_, searchResults, err := n.store.SearchHives(ctx, query, model.HiveSearchFilter{}, 0, 6)
	if err != nil {
		return nil, err
	}

	// Extract hive IDs from search results
	var hiveIDs []string
	for _, result := range searchResults {
		hiveIDs = append(hiveIDs, result.ContentID)
	}

	// If no search results, return empty
	if len(hiveIDs) == 0 {
		return []model.RelatedHivesResponse{}, nil
	}

	//TODO: optimize later to only return search results in 1 query
	hives, err := n.store.GetRelatedHives(ctx, hiveIDs)
	if err != nil {
		return nil, err
	}

	return hives, nil
}

func (n *SearchClient) SearchHoneycombsShort(ctx context.Context, query string) ([]model.RelatedHoneycombsResponse, error) {
	_, searchResults, err := n.store.SearchHoneycombs(ctx, query, model.HoneycombsSearchFilter{}, 0, 6)
	if err != nil {
		return nil, err
	}

	// Extract hive IDs from search results
	var honeycombIDs []string
	for _, result := range searchResults {
		honeycombIDs = append(honeycombIDs, result.ContentID)
	}

	// If no search results, return empty
	if len(honeycombIDs) == 0 {
		return []model.RelatedHoneycombsResponse{}, nil
	}

	//TODO: optimize later to only return search results in 1 query
	honeycombs, err := n.store.GetRelatedHoneycombs(ctx, honeycombIDs)
	if err != nil {
		return nil, err
	}

	return honeycombs, nil
}

func (n *SearchClient) SearchHivesWithMatchingPosts(ctx context.Context, query string, hiveNameQuery *string, offset, limit int) ([]model.RelatedHivesResponse, error) {
	hives, err := n.store.GetHivesForSearchedPosts(ctx, query, hiveNameQuery, offset, limit)
	if err != nil {
		return nil, err
	}
	return hives, nil
}

func (n *SearchClient) SearchHoneycombsWithMatchingPosts(ctx context.Context, query string, honeycombNameQuery *string, offset, limit int) ([]model.RelatedHoneycombsResponse, error) {
	honeycombs, err := n.store.GetHoneycombsForSearchedPosts(ctx, query, honeycombNameQuery, offset, limit)
	if err != nil {
		return nil, err
	}
	return honeycombs, nil
}

func (n *SearchClient) SearchUsersWithMatchingPosts(ctx context.Context, query string, expertNameQuery *string, offset, limit int) ([]model.UserShortResponse, error) {
	experts, err := n.store.GetExpertsForSearchedPosts(ctx, query, expertNameQuery, offset, limit)
	if err != nil {
		return nil, err
	}
	return experts, nil
}

func (n *SearchClient) SearchExpertsWithMatchingSkills(ctx context.Context, query string, skillNameQuery *string, offset, limit int) ([]model.SkillResponse, error) {
	skills, err := n.store.GetSkillsForSearchedExperts(ctx, query, skillNameQuery, offset, limit)
	if err != nil {
		return nil, err
	}
	return skills, nil
}

func (n *SearchClient) SearchExpertsWithMatchingCities(ctx context.Context, query string, cityNameQuery *string, inUsaOnly *bool, offset, limit int) ([]string, error) {
	cities, err := n.store.GetCitiesForSearchedExperts(ctx, query, cityNameQuery, inUsaOnly, offset, limit)
	if err != nil {
		return nil, err
	}
	return cities, nil
}

func (u *SearchClient) updateResourcesWithPresignedURLs(ctx context.Context, resourcesJSON string, mediaPaths []string) (string, error) {
	if len(mediaPaths) == 0 {
		return resourcesJSON, nil
	}
	var doc map[string]interface{}
	if err := json.Unmarshal([]byte(resourcesJSON), &doc); err != nil {
		return resourcesJSON, err
	}
	idx := 0
	var replace func(node map[string]interface{})
	replace = func(node map[string]interface{}) {
		if nodeType, ok := node["type"].(string); ok && nodeType == "image" {
			if attrs, ok := node["attrs"].(map[string]interface{}); ok && idx < len(mediaPaths) {
				if u.gcsClient != nil {
					presigned, err := u.gcsClient.GetPresignedURL(ctx, mediaPaths[idx], 24*time.Hour)
					if err != nil {
						u.logger.Warn("failed to get presigned url for resource image", zap.Error(err), zap.String("path", mediaPaths[idx]))
						attrs["src"] = mediaPaths[idx]
					} else {
						attrs["src"] = presigned
					}
				} else {
					attrs["src"] = mediaPaths[idx]
				}
				idx++
			}
		}
		if content, ok := node["content"].([]interface{}); ok {
			for _, item := range content {
				if itemMap, ok := item.(map[string]interface{}); ok {
					replace(itemMap)
				}
			}
		}
	}
	replace(doc)
	updated, err := json.Marshal(doc)
	if err != nil {
		return resourcesJSON, err
	}
	// Fix escaped ampersands that json.Marshal introduces
	result := strings.ReplaceAll(string(updated), "\\u0026", "&")
	// Also fix backslash-escaped ampersands that might be in the original URLs
	result = strings.ReplaceAll(result, "\\&", "&")
	return result, nil
}
