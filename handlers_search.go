package handlers

import (
	"errors"
	"net/http"
	"sort"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/hivemindd/kit/auth"
	"github.com/hivemindd/kit/errorsx"
	"github.com/hivemindd/kit/ginutil"
	honeycombModel "github.com/hivemindd/kit/honeycomb/model"
	"github.com/hivemindd/search-service/internal/model"
	"go.uber.org/zap"
)

func (s *Service) Health(c *gin.Context) {
	ginutil.JSON(c, nil, "Success")
}

func (s *Service) SearchAll(c *gin.Context, params SearchAllParams) {

	searchAllItems, err := s.SearchClient.SearchAll(c, params.Query)
	if err != nil {
		errMsg := "failed to get search posts"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}
	ginutil.JSON(c, convertToSearchAllItemsResponse(searchAllItems), "Search all items retrieved successfully")
}

func (s *Service) SearchPosts(c *gin.Context, params SearchPostsParams) {
	var req PostSearchFilter
	err := c.BindJSON(&req)
	if err != nil {
		ginutil.JSONError(c, http.StatusBadRequest, nil, "%v", err)
		return
	}

	var postedDate *string
	if req.PostedDate != nil && *req.PostedDate != "" {
		dateStr := string(*req.PostedDate)
		postedDate = &dateStr
	}

	filter := model.PostSearchFilter{
		PostedDate: postedDate,
		PostType:   req.PostType,
		PostedIn:   req.PostedIn,
		PostedBy:   req.PostedBy,
		Honeycombs: req.Honeycombs,
	}

	onboardingStatus := getOnboardingStatus(c)
	if onboardingStatus == "" {
		errorsx.HandleError(c, errors.New("onboarding status is required"))
		return
	}

	totalSearchResultCount, posts, err := s.SearchClient.SearchPosts(c, ginutil.UserIDFromJWT(c), onboardingStatus, params.Query, filter, params.Offset, params.Limit)
	if err != nil {
		errMsg := "failed to get search posts"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}

	if len(posts) == 0 {
		ginutil.JSON(c, []PostResponse{}, "no posts found")
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status":     http.StatusOK,
		"message":    "Success",
		"error":      false,
		"data":       convertToPostResponse(posts),
		"totalCount": totalSearchResultCount,
	})

}

func (s *Service) SearchExperts(c *gin.Context, params SearchExpertsParams) {
	var req ExpertSearchFilter
	err := c.BindJSON(&req)
	if err != nil {
		ginutil.JSONError(c, http.StatusBadRequest, nil, "%v", err)
		return
	}

	filter := model.ExpertSearchFilter{
		IsUSOnly:       req.IsUSOnly,
		Cities:         req.Cities,
		AvailabileNow:  req.AvailabileNow,
		VerifiedExpert: req.VerifiedExpert,
		Skills:         req.Skills,
	}

	totalSearchResultCount, experts, err := s.SearchClient.SearchExperts(c, ginutil.UserIDFromJWT(c), params.Query, filter, params.Offset, params.Limit)
	if err != nil {
		errMsg := "failed to get search experts"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}

	if len(experts) == 0 {
		ginutil.JSON(c, []ExpertResponse{}, "no experts found")
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status":     http.StatusOK,
		"message":    "Success",
		"error":      false,
		"data":       convertToExpertResponse(experts),
		"totalCount": totalSearchResultCount,
	})
}

func (s *Service) SearchHives(c *gin.Context, params SearchHivesParams) {
	var req HiveSearchFilter
	err := c.BindJSON(&req)
	if err != nil {
		ginutil.JSONError(c, http.StatusBadRequest, nil, "%v", err)
		return
	}

	filter := model.HiveSearchFilter{
		MinMembers: req.MinMembers,
		MaxMembers: req.MaxMembers,
	}

	if (req.MinMembers != nil && *req.MinMembers >= 0 && req.MaxMembers == nil) ||
		(req.MaxMembers != nil && *req.MaxMembers >= 0 && req.MinMembers == nil) {
		ginutil.JSONError(c, http.StatusBadRequest, nil, "both minMembers and maxMembers are required")
		return
	}

	if req.MinMembers != nil && req.MaxMembers != nil && *req.MinMembers > *req.MaxMembers {
		ginutil.JSONError(c, http.StatusBadRequest, nil, "minMembers cannot be greater than maxMembers")
		return
	}

	totalSearchResultCount, hives, err := s.SearchClient.SearchHives(c, ginutil.UserIDFromJWT(c), params.Query, filter, params.Offset, params.Limit)
	if err != nil {
		errMsg := "failed to get search hives"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}

	if len(hives) == 0 {
		if req.MinMembers != nil && req.MaxMembers != nil {
			ginutil.JSON(c, []HiveResponse{}, "no hives found with the specified member count range")
		} else {
			ginutil.JSON(c, []HiveResponse{}, "no hives found")
		}
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status":     http.StatusOK,
		"message":    "Success",
		"error":      false,
		"data":       convertToHiveResponse(hives),
		"totalCount": totalSearchResultCount,
	})
}

func (s *Service) SearchHoneycombs(c *gin.Context, params SearchHoneycombsParams) {
	var req HoneycombsSearchFilter
	err := c.BindJSON(&req)
	if err != nil {
		ginutil.JSONError(c, http.StatusBadRequest, nil, "%v", err)
		return
	}

	filter := model.HoneycombsSearchFilter{
		MinPosts: req.MinPosts,
		MaxPosts: req.MaxPosts,
	}

	if (req.MinPosts != nil && *req.MinPosts >= 0 && req.MaxPosts == nil) ||
		(req.MaxPosts != nil && *req.MaxPosts >= 0 && req.MinPosts == nil) {
		ginutil.JSONError(c, http.StatusBadRequest, nil, "both minPosts and maxPosts are required")
		return
	}

	if req.MinPosts != nil && req.MaxPosts != nil && *req.MinPosts > *req.MaxPosts {
		ginutil.JSONError(c, http.StatusBadRequest, nil, "minPosts cannot be greater than maxPosts")
		return
	}

	totalSearchResultCount, honeycombs, err := s.SearchClient.SearchHoneycombs(c, params.Query, filter, params.Offset, params.Limit)
	if err != nil {
		errMsg := "failed to get search honeycombs"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}

	if len(honeycombs) == 0 {
		if req.MinPosts != nil && req.MaxPosts != nil {
			ginutil.JSON(c, []HoneycombResponse{}, "no honeycombs found with the specified post count range")
		} else {
			ginutil.JSON(c, []HoneycombResponse{}, "no honeycombs found")
		}
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status":     http.StatusOK,
		"message":    "Success",
		"error":      false,
		"data":       convertToHoneycombResponse(honeycombs),
		"totalCount": totalSearchResultCount,
	})
}

func (s *Service) SearchExpertsShort(c *gin.Context, params SearchExpertsShortParams) {
	experts, err := s.SearchClient.SearchExpertsShort(c, params.Query, ginutil.UserIDFromJWT(c))
	if err != nil {
		errMsg := "failed to get search experts short"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}
	ginutil.JSON(c, convertToExpertShortResponse(experts), "Search experts short retrieved successfully")
}

func (s *Service) SearchHivesShort(c *gin.Context, params SearchHivesShortParams) {
	hives, err := s.SearchClient.SearchHivesShort(c, params.Query)
	if err != nil {
		errMsg := "failed to get search hives short"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}
	ginutil.JSON(c, convertToHiveShortResponse(hives), "Search hives short retrieved successfully")
}

func (s *Service) SearchHoneycombsShort(c *gin.Context, params SearchHoneycombsShortParams) {
	honeycombs, err := s.SearchClient.SearchHoneycombsShort(c, params.Query)
	if err != nil {
		errMsg := "failed to get search honeycombs short"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}
	ginutil.JSON(c, convertToRelatedHoneycombShortResponse(honeycombs), "Search honeycombs short retrieved successfully")
}

func (s *Service) SearchHivesWithMatchingPosts(c *gin.Context, params SearchHivesWithMatchingPostsParams) {
	hives, err := s.SearchClient.SearchHivesWithMatchingPosts(c, params.Query, params.HiveName, params.Offset, params.Limit)
	if err != nil {
		errMsg := "failed to get search hives with matching posts"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}
	ginutil.JSON(c, convertToHiveShortResponse(hives), "Search hives with matching posts retrieved successfully")
}

func (s *Service) SearchHoneycombsWithMatchingPosts(c *gin.Context, params SearchHoneycombsWithMatchingPostsParams) {
	honeycombs, err := s.SearchClient.SearchHoneycombsWithMatchingPosts(c, params.Query, params.HoneycombName, params.Offset, params.Limit)
	if err != nil {
		errMsg := "failed to get search honeycombs with matching posts"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}
	ginutil.JSON(c, convertToRelatedHoneycombShortResponse(honeycombs), "Search honeycombs with matching posts retrieved successfully")
}

func (s *Service) SearchUsersWithMatchingPosts(c *gin.Context, params SearchUsersWithMatchingPostsParams) {
	users, err := s.SearchClient.SearchUsersWithMatchingPosts(c, params.Query, params.UserName, params.Offset, params.Limit)
	if err != nil {
		errMsg := "failed to get search users with matching posts"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}
	ginutil.JSON(c, convertToShortUserProfileResponse(users), "Search users with matching posts retrieved successfully")
}

func (s *Service) SearchExpertsWithMatchingSkills(c *gin.Context, params SearchExpertsWithMatchingSkillsParams) {
	experts, err := s.SearchClient.SearchExpertsWithMatchingSkills(c, params.Query, params.SkillName, params.Offset, params.Limit)
	if err != nil {
		errMsg := "failed to get search experts with matching skills"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}
	ginutil.JSON(c, convertToSkillResponse(experts), "Search experts with matching skills retrieved successfully")
}

func (s *Service) SearchExpertsWithMatchingCities(c *gin.Context, params SearchExpertsWithMatchingCitiesParams) {
	cities, err := s.SearchClient.SearchExpertsWithMatchingCities(c, params.Query, params.CityName, params.InUsaOnly, params.Offset, params.Limit)
	if err != nil {
		errMsg := "failed to get search experts with matching cities"
		s.Logger.Error(errMsg, zap.Error(err))
		errorsx.HandleError(c, err)
		return
	}
	ginutil.JSON(c, cities, "Search experts with matching cities retrieved successfully")
}

func getOnboardingStatus(c *gin.Context) string {
	var onboardingStatus string
	claims := auth.GetClaims(c)
	if claims != nil {
		onboardingStatus = claims.OnboardingStatus
	}
	return onboardingStatus
}

func convertToPostResponse(posts []model.PostResponse) []PostResponse {
	var postResponses []PostResponse
	for _, post := range posts {
		postResponses = append(postResponses, PostResponse{
			DocumentID:    post.DocumentID,
			PostType:      PostResponsePostType(post.PostType),
			Title:         post.Title,
			Description:   post.Description,
			CreatedAt:     post.CreatedAt,
			HoneyCombs:    convertToHoneycombShortResponse(post.HoneyCombs),
			HiveID:        post.HiveID,
			HiveName:      post.HiveName,
			Author:        convertToExpertProfileResponse(&post),
			IsFollowing:   post.IsFollowing,
			IsCreator:     post.IsCreator,
			IsLiked:       post.IsLiked,
			IsSaved:       post.IsSaved,
			LikesCount:    post.LikesCount,
			CommentsCount: post.CommentsCount,
		})
	}
	return postResponses
}

func convertToHoneycombShortResponse(honeycombs []honeycombModel.Honeycomb) []HoneycombShortResponse {
	var honeycombShortResponses []HoneycombShortResponse
	for _, honeycomb := range honeycombs {
		honeycombShortResponses = append(honeycombShortResponses, HoneycombShortResponse{
			DocumentId: honeycomb.DocumentID,
			Name:       honeycomb.Name,
		})
	}
	return honeycombShortResponses
}

func convertToExpertShortResponse(experts []model.RelatedExpertResponse) []BasicExpertDetails {
	var expertShortResponses []BasicExpertDetails
	for _, expert := range experts {
		expertShortResponses = append(expertShortResponses, BasicExpertDetails{
			Avatar:       expert.Avatar,
			ExpertID:     expert.ExpertID,
			FirstName:    expert.FirstName,
			LastName:     expert.LastName,
			Username:     expert.Username,
			Bio:          expert.Bio,
			City:         expert.City,
			Country:      expert.Country,
			IsFollowing:  expert.IsFollowing,
			IsOwnProfile: expert.IsOwnProfile,
		})
	}
	return expertShortResponses
}

func convertToHiveShortResponse(hives []model.RelatedHivesResponse) []BasicHiveDetails {
	var hiveShortResponses []BasicHiveDetails
	for _, hive := range hives {
		hiveShortResponses = append(hiveShortResponses, BasicHiveDetails{
			HiveID: hive.HiveID,
			Name:   hive.HiveName,
		})
	}
	return hiveShortResponses
}

func convertToRelatedHoneycombShortResponse(honeycombs []model.RelatedHoneycombsResponse) []HoneycombShortResponse {
	var honeycombShortResponses []HoneycombShortResponse
	for _, honeycomb := range honeycombs {
		honeycombShortResponses = append(honeycombShortResponses, HoneycombShortResponse{
			DocumentId: honeycomb.HoneycombID,
			Name:       honeycomb.HoneycombName,
		})
	}
	return honeycombShortResponses
}

func convertToHiveResponse(hives []model.HivesResponse) []HiveResponse {
	var hiveResponses []HiveResponse
	for _, hive := range hives {
		hiveResponses = append(hiveResponses, HiveResponse{
			HiveID:      hive.HiveID,
			Name:        hive.Name,
			Avatar:      hive.Avatar,
			Description: hive.Description,
			MemberCount: hive.MemberCount,
			IsFollowing: hive.IsFollowing,
		})
	}
	return hiveResponses
}

func convertToExpertResponse(experts []model.ExpertResponse) []ExpertResponse {
	var expertResponses []ExpertResponse
	for _, expert := range experts {
		skills := append([]string{}, expert.Skills...)

		sort.SliceStable(skills, func(i, j int) bool {
			return strings.ToLower(skills[i]) < strings.ToLower(skills[j])
		})

		expertResponses = append(expertResponses, ExpertResponse{
			ExpertID:         expert.ExpertID,
			FirstName:        expert.FirstName,
			LastName:         expert.LastName,
			Username:         expert.Username,
			Avatar:           expert.Avatar,
			Title:            expert.Title,
			Bio:              expert.Bio,
			City:             expert.City,
			Country:          expert.Country,
			Skills:           skills,
			OnboardingStatus: ExpertResponseOnboardingStatus(expert.OnboardingStatus),
			IsAvailable:      expert.IsAvailable,
			IsFollowing:      expert.IsFollowing,
			IsOwnProfile:     expert.IsOwnProfile,
		})
	}
	return expertResponses
}

func convertToHoneycombResponse(honeycombs []model.HoneycombsResponse) []HoneycombResponse {
	var honeycombResponses []HoneycombResponse
	for _, honeycomb := range honeycombs {
		honeycombResponses = append(honeycombResponses, HoneycombResponse{
			HoneycombID: honeycomb.HoneycombID,
			Name:        honeycomb.Name,
			PostCount:   honeycomb.PostCount,
		})
	}
	return honeycombResponses
}

func convertToSearchAllItemsResponse(result *model.SearchResultConsolidated) SearchResultConsolidated {
	if result == nil {
		return SearchResultConsolidated{
			Experts:    nil,
			Hives:      nil,
			Honeycombs: nil,
		}
	}
	var response SearchResultConsolidated
	// Convert experts using the inline struct type from SearchResultConsolidated
	for _, expert := range result.Experts {
		response.Experts = append(response.Experts, ExpertShortResponse{
			Avatar:    expert.Avatar,
			ExpertID:  expert.ExpertID,
			FirstName: expert.FirstName,
			LastName:  expert.LastName,
			Username:  expert.Username,
		})
	}

	// Convert hives using the inline struct type from SearchResultConsolidated
	for _, hive := range result.Hives {
		response.Hives = append(response.Hives, HiveShortResponse{
			Avatar: hive.Avatar,
			HiveID: hive.HiveID,
			Name:   hive.Name,
		})
	}

	// Convert honeycombs using the existing HoneycombShortResponse type
	for _, honeycomb := range result.Honeycombs {
		response.Honeycombs = append(response.Honeycombs, HoneycombShortResponse{
			DocumentId: honeycomb.HoneycombID,
			Name:       honeycomb.Name,
		})
	}

	return response
}

func convertToExpertProfileResponse(post *model.PostResponse) *ExpertProfileResponse {
	if post.AuthorID != nil && post.Author != nil {
		return &ExpertProfileResponse{
			AuthorID:  *post.AuthorID,
			Avatar:    post.Author.Avatar,
			FirstName: post.Author.FirstName,
			LastName:  post.Author.LastName,
			Username:  post.Author.Username,
		}
	}
	return nil
}

func convertToShortUserProfileResponse(users []model.UserShortResponse) []ShortUserProfileResponse {
	var userShortResponses []ShortUserProfileResponse
	for _, user := range users {
		userShortResponses = append(userShortResponses, ShortUserProfileResponse{
			UserID:    user.UserID,
			FirstName: user.FirstName,
			LastName:  user.LastName,
			Username:  user.Username,
		})
	}
	return userShortResponses
}

func convertToSkillResponse(skills []model.SkillResponse) []SkillResponse {
	var skillResponses []SkillResponse
	for _, skill := range skills {
		skillResponses = append(skillResponses, SkillResponse{
			SkillID:   skill.SkillID,
			SkillName: skill.SkillName,
		})
	}
	return skillResponses
}
