package store

import (
	"context"
	"strings"
	"time"

	"github.com/hivemindd/search-service/internal/model"
)

// TODO: add honeycomb join
// PostScanGorm is a helper struct for GORM scanning with proper tags
type PostScanGorm struct {
	DocumentID          string    `gorm:"column:document_id"`
	PostType            string    `gorm:"column:post_type"`
	Title               string    `gorm:"column:title"`
	Description         string    `gorm:"column:description"`
	DescriptionMediaRaw string    `json:"-" gorm:"column:description_media"`
	HiveName            string    `gorm:"column:hive_name"`
	HiveDocumentID      string    `gorm:"column:hive_document_id"`
	AuthorID            string    `gorm:"column:author_id"`
	CreatedAt           time.Time `gorm:"column:created_at"`
	LikesCount          int       `gorm:"column:like_count"`
	CommentsCount       int       `gorm:"column:comment_count"`
	IsFollowing         bool      `gorm:"column:is_following"`
	FirstName           string    `gorm:"column:first_name"`
	LastName            string    `gorm:"column:last_name"`
	Username            string    `gorm:"column:username"`
	Avatar              string    `gorm:"column:avatar"`
	IsSaved             bool      `gorm:"column:is_saved"`
	IsLiked             bool      `gorm:"column:is_liked"`
}

func (p *PostgresStore) GetHivePosts(ctx context.Context, userID, userOnboardingStatus string, hivePostIDs []string) ([]model.PostResponse, error) {
	var scanResults []PostScanGorm

	query := p.db.WithContext(ctx).
		Table("posts").
		Select(`
			posts.document_id, 
			posts.post_type, 
			posts.title, 
			posts.description, 
			posts.description_media, 
			posts.hive_id,
			hives.document_id as hive_document_id, 
			hives.name as hive_name, 
			posts.author_id,
			posts.created_at,
			COALESCE(posts.like_count, 0) as like_count, 
			COALESCE(posts.comment_count, 0) as comment_count,
			CASE WHEN saved_posts.user_id IS NOT NULL THEN true ELSE false END AS is_saved,
			CASE WHEN likes.user_id IS NOT NULL THEN true ELSE false END AS is_liked,
			CASE WHEN hive_members.user_id IS NOT NULL THEN true ELSE false END AS is_following`).
		Joins("LEFT JOIN hives ON posts.hive_id = hives.id").
		Joins("LEFT JOIN saved_posts ON posts.id = saved_posts.post_id AND saved_posts.user_id = ?", userID).
		Joins("LEFT JOIN likes ON posts.id = likes.post_id AND likes.user_id = ?", userID).
		Joins("LEFT JOIN hive_members ON posts.hive_id = hive_members.hive_id AND hive_members.user_id = ?", userID).
		Where("posts.document_id IN (?) and posts.status = ?", hivePostIDs, "published")

	// Apply user-based filtering
	if userID != "" {
		// For authenticated users, apply filtering based on onboarding status
		if userOnboardingStatus == "engaged" {
			// Engaged users: show public + private_hivemindd posts + private posts if user is member of hive
			query = query.Where(`
				posts.post_type = ? OR 
				posts.post_type = ? OR 
				(posts.post_type = ? AND EXISTS (
					SELECT 1 FROM hive_members 
					WHERE hive_members.user_id = ? 
					AND hive_members.hive_id = posts.hive_id
					AND hive_members.deleted_at IS NULL
				))`,
				"public",
				"private_hivemindd",
				"private",
				userID)
		} else if userOnboardingStatus == "verified" {
			// Verified users: show all types of posts - no additional filtering needed
		} else {
			// Default case for other onboarding statuses: show only public posts
			query = query.Where("posts.post_type = ?", "public")
		}

		// exclude reported and hidden posts
		query = query.Where("posts.id NOT IN (SELECT post_id FROM reports WHERE reporter_id = ?)", userID)
		query = query.Where("posts.id NOT IN (SELECT post_id FROM hidden_posts WHERE user_id = ?)", userID)
	}

	err := query.Find(&scanResults).Error
	if err != nil {
		return nil, err
	}

	// Convert scan results to PostResponse
	posts := make([]model.PostResponse, len(scanResults))

	for i, result := range scanResults {
		// Convert hive_id to pointer
		var hiveName *string
		var authorID *string
		var hiveDocumentID *string

		if result.HiveDocumentID != "" {
			hiveDocumentID = &result.HiveDocumentID
		}
		if result.HiveName != "" {
			hiveName = &result.HiveName
		}
		if result.AuthorID != "" {
			authorID = &result.AuthorID
		}

		posts[i] = model.PostResponse{
			DocumentID:    result.DocumentID,
			PostType:      model.PostType(result.PostType),
			CreatedAt:     result.CreatedAt,
			Title:         result.Title,
			Description:   result.Description,
			HiveID:        hiveDocumentID,
			HiveName:      hiveName,
			AuthorID:      authorID,
			LikesCount:    result.LikesCount,
			CommentsCount: result.CommentsCount,
			IsFollowing:   result.IsFollowing,
			IsCreator:     false,
			IsLiked:       result.IsLiked,
			IsSaved:       false,
		}

		// Parse description media from raw string
		posts[i].DescriptionMedia, _ = parsePgStringArray(result.DescriptionMediaRaw)
	}

	// Parse description media from raw string (temporarily disabled)

	return posts, nil
}

// parsePgStringArray parses a PostgreSQL array string representation into a Go string slice
func parsePgStringArray(pgArray string) ([]string, error) {
	trimmed := strings.Trim(pgArray, "{}")
	if trimmed == "" {
		return []string{}, nil
	}
	parts := strings.Split(trimmed, ",")
	for i, v := range parts {
		parts[i] = strings.Trim(v, `"`)
	}
	return parts, nil
}

func (p *PostgresStore) GetExpertsShortProfile(ctx context.Context, expertIDs []string) ([]model.ExpertShortResponse, error) {
	var experts []model.ExpertShortResponse

	err := p.db.WithContext(ctx).
		Table("experts").
		Select("user_id as expert_id, first_name, last_name, username, avatar").
		Where("deleted_at IS NULL AND user_id IN (?)", expertIDs).
		Scan(&experts).Error

	if err != nil {
		return nil, err
	}

	return experts, nil
}

func (p *PostgresStore) GetHivesShortProfile(ctx context.Context, hiveIDs []string) ([]model.HiveShortResponse, error) {
	var hives []model.HiveShortResponse

	err := p.db.WithContext(ctx).
		Table("hives").
		Select("hives.document_id as hive_id, hives.name, COALESCE(hives.profile_image_path, '') as avatar").
		Where("hives.deleted_at IS NULL AND hives.document_id IN (?)", hiveIDs).
		Scan(&hives).Error

	if err != nil {
		return nil, err
	}

	return hives, nil
}

func (p *PostgresStore) GetHoneycombsShortProfile(ctx context.Context, honeycombIDs []string) ([]model.HoneycombsResponse, error) {
	var honeycombs []model.HoneycombsResponse

	err := p.db.WithContext(ctx).
		Table("honeycombs").
		Select("honeycombs.document_id as honeycomb_id, honeycombs.name, 0 as post_count").
		Where("honeycombs.deleted_at IS NULL AND honeycombs.document_id IN (?)", honeycombIDs).
		Scan(&honeycombs).Error

	if err != nil {
		return nil, err
	}

	return honeycombs, nil
}

func (p *PostgresStore) GetHives(ctx context.Context, userID string, hiveIDs []string) ([]model.HivesResponse, error) {
	var hives []model.HivesResponse

	query := p.db.WithContext(ctx).Raw(`
		SELECT 
			h.document_id as hive_id,
			h.name,
			COALESCE(h.profile_image_path, '') as avatar,
			h.description,
			COALESCE(member_count.count, 0) as member_count,
			CASE WHEN user_membership.user_id IS NOT NULL THEN true ELSE false END as is_following
		FROM hives h
			LEFT JOIN (
				SELECT 
					hive_id, 
					COUNT(*) as count 
				FROM hive_members 
				WHERE deleted_at IS NULL 
				GROUP BY hive_id
			) member_count ON h.id = member_count.hive_id
			LEFT JOIN (
				SELECT DISTINCT hive_id, user_id 
				FROM hive_members 
				WHERE user_id = COALESCE(NULLIF(?, ''), NULL) AND deleted_at IS NULL
			) user_membership ON h.id = user_membership.hive_id
		WHERE h.deleted_at IS NULL AND h.document_id IN (?)
	`, userID, hiveIDs)

	err := query.Scan(&hives).Error
	if err != nil {
		return nil, err
	}

	return hives, nil
}

func (p *PostgresStore) GetExperts(ctx context.Context, userID string, expertIDs []string) ([]model.ExpertResponse, error) {
	var experts []model.ExpertResponse

	query := p.db.WithContext(ctx).Raw(`
		SELECT 
			e.user_id as expert_id,
			e.first_name,
			e.last_name,
			e.username,
			e.avatar,
			e.title,
			e.about_me as bio,
			e.city,
			e.country,
			COALESCE(skills_agg.skills, '{}') as skills,
			'verified' as onboarding_status,
			CASE 
				WHEN e.availability = 'Available Now' THEN true 
				ELSE false 
			END as is_available,
			CASE 
				WHEN user_follows.follower_id IS NOT NULL THEN true 
				ELSE false 
			END as is_following
		FROM experts e
		LEFT JOIN (
			SELECT 
				expert_id,
				array_agg(name) as skills
			FROM skills 
			WHERE deleted_at IS NULL
			GROUP BY expert_id
		) skills_agg ON e.id = skills_agg.expert_id
		LEFT JOIN (
			SELECT DISTINCT follower_id, followee_id 
			FROM follows 
			WHERE follower_id = (SELECT id FROM experts WHERE user_id = COALESCE(NULLIF(?, ''), NULL)) 
			AND deleted_at IS NULL
		) user_follows ON e.id = user_follows.followee_id
		WHERE e.deleted_at IS NULL AND e.user_id IN (?)
	`, userID, expertIDs)

	err := query.Scan(&experts).Error
	if err != nil {
		return nil, err
	}

	return experts, nil
}

func (p *PostgresStore) GetHoneycombs(ctx context.Context, honeycombIDs []string) ([]model.HoneycombsResponse, error) {
	var honeycombs []model.HoneycombsResponse

	query := p.db.WithContext(ctx).Raw(`
		SELECT 
			h.document_id as honeycomb_id,
			h.name,
			(
				COALESCE(hive_posts.count, 0) + 
				COALESCE(expert_posts.count, 0)
			) as post_count
		FROM honeycombs h
		LEFT JOIN (
			SELECT 
				honeycomb_id, 
				COUNT(*) as count 
			FROM honeycomb_hive_posts 
			WHERE deleted_at IS NULL 
			GROUP BY honeycomb_id
		) hive_posts ON h.id = hive_posts.honeycomb_id
		LEFT JOIN (
			SELECT 
				honeycomb_id, 
				COUNT(*) as count 
			FROM honeycomb_expert_posts 
			WHERE deleted_at IS NULL 
			GROUP BY honeycomb_id
		) expert_posts ON h.id = expert_posts.honeycomb_id
		WHERE h.deleted_at IS NULL AND h.document_id IN (?)
	`, honeycombIDs)

	err := query.Scan(&honeycombs).Error
	if err != nil {
		return nil, err
	}

	return honeycombs, nil
}

func (p *PostgresStore) GetExpertPosts(ctx context.Context, userID, userOnboardingStatus string, expertPostIDs []string) ([]model.PostResponse, error) {
	var id uint
	var err error
	var scanResults []PostScanGorm

	// get expert id - the record primary id
	if userID != "" {
		id, err = p.GetExpertID(ctx, userID)
		if err != nil {
			return nil, err
		}
	}

	query := p.db.WithContext(ctx).
		Table("expert_posts").
		Select(`expert_posts.document_id, 
		        expert_posts.post_type, 
		        expert_posts.title, 
		        expert_posts.description, 
		        expert_posts.description_media, 
				experts.user_id as author_id,
				expert_posts.created_at,
				experts.first_name,
				experts.last_name,
				experts.username,
				experts.avatar,
				COALESCE(expert_posts.like_count, 0) as like_count, 
				COALESCE(expert_posts.comment_count, 0) as comment_count,
		        CASE WHEN expert_saved_posts.user_id IS NOT NULL THEN true ELSE false END AS is_saved,
				CASE WHEN expert_post_likes.user_id IS NOT NULL THEN true ELSE false END AS is_liked,
				CASE WHEN follows.follower_id IS NOT NULL THEN true ELSE false END AS is_following`).
		Joins("LEFT JOIN experts ON expert_posts.author_id = experts.id").
		Joins("LEFT JOIN expert_saved_posts ON expert_posts.id = expert_saved_posts.post_id AND expert_saved_posts.user_id = ?", userID).
		Joins("LEFT JOIN expert_post_likes ON expert_posts.id = expert_post_likes.post_id AND expert_post_likes.user_id = ?", userID).
		Joins("LEFT JOIN follows ON expert_posts.author_id = follows.followee_id AND follows.follower_id = ?", id).
		Where("expert_posts.document_id IN (?) and expert_posts.status = ?", expertPostIDs, "published")

	// Apply user-based filtering
	if userID != "" {
		// For authenticated users, apply filtering based on onboarding status
		if userOnboardingStatus == "engaged" {
			// Engaged users: show public + private posts if user is following the expert
			query = query.Where(`
				expert_posts.post_type = ? OR 
				(expert_posts.post_type = ? AND EXISTS (
					SELECT 1 FROM follows 
					WHERE follows.followee_id = ?
					AND follows.followee_id = expert_posts.author_id
					AND follows.deleted_at IS NULL
				))`,
				"public",
				"private",
				userID)
		} else if userOnboardingStatus == "verified" {
			// Verified users: show all types of posts - no additional filtering needed
		} else {
			// Default case for other onboarding statuses: show only public posts
			query = query.Where("expert_posts.post_type = ?", "public")
		}

		// exclude reported and hidden posts
		query = query.Where("expert_posts.id NOT IN (SELECT post_id FROM expert_post_reports WHERE reporter_id = ?)", userID)
		query = query.Where("expert_posts.id NOT IN (SELECT post_id FROM expert_hidden_posts WHERE user_id = ?)", userID)
	}

	err = query.Find(&scanResults).Error
	if err != nil {
		return nil, err
	}

	// Convert scan results to PostResponse
	posts := make([]model.PostResponse, len(scanResults))

	for i, result := range scanResults {
		// Convert hive_id to pointer
		var hiveID *string
		var hiveName *string
		var authorID *string

		if result.HiveDocumentID != "" {
			hiveID = &result.HiveDocumentID
		}
		if result.HiveName != "" {
			hiveName = &result.HiveName
		}
		if result.AuthorID != "" {
			authorID = &result.AuthorID
		}

		author := model.ExpertProfile{
			FirstName: result.FirstName,
			LastName:  result.LastName,
			Username:  result.Username,
			Avatar:    result.Avatar,
		}

		posts[i] = model.PostResponse{
			DocumentID:    result.DocumentID,
			PostType:      model.PostType(result.PostType),
			CreatedAt:     result.CreatedAt,
			Title:         result.Title,
			Description:   result.Description,
			HiveID:        hiveID,
			HiveName:      hiveName,
			AuthorID:      authorID,
			LikesCount:    result.LikesCount,
			CommentsCount: result.CommentsCount,
			Author:        &author,
			IsFollowing:   result.IsFollowing,
			IsCreator:     false,
			IsSaved:       result.IsSaved,
			IsLiked:       result.IsLiked,
		}

		// Parse description media from raw string
		posts[i].DescriptionMedia, _ = parsePgStringArray(result.DescriptionMediaRaw)
	}

	// Parse description media from raw string (temporarily disabled)/

	return posts, nil
}

func (p *PostgresStore) GetExpertID(ctx context.Context, userID string) (uint, error) {
	var id uint

	err := p.db.WithContext(ctx).
		Table("experts").
		Select("id").
		Where("user_id = ?", userID).
		Where("deleted_at IS NULL").
		Scan(&id).Error

	if err != nil {
		return 0, err
	}

	return id, nil
}

func (p *PostgresStore) GetRelatedExperts(ctx context.Context, userID string) ([]model.RelatedExpertResponse, error) {
	var experts []model.RelatedExpertResponse

	query := p.db.WithContext(ctx).Raw(`
		SELECT 
			e.user_id as expert_id,
			e.first_name,
			e.last_name,
			e.username,
			e.avatar,
			e.city,
			e.country,
			e.about_me as bio,
			CASE 
				WHEN user_follows.follower_id IS NOT NULL THEN true 
				ELSE false 
			END as is_following
		FROM experts e
		LEFT JOIN (
			SELECT DISTINCT follower_id, followee_id 
			FROM follows 
			WHERE follower_id = (SELECT id FROM experts WHERE user_id = COALESCE(NULLIF(?, ''), NULL)) 
			AND deleted_at IS NULL
		) user_follows ON e.id = user_follows.followee_id
		WHERE e.deleted_at IS NULL
		ORDER BY e.created_at DESC
		LIMIT 2
	`, userID)

	err := query.Scan(&experts).Error
	if err != nil {
		return nil, err
	}

	return experts, nil
}

func (p *PostgresStore) GetRelatedHives(ctx context.Context, hiveIDs []string) ([]model.RelatedHivesResponse, error) {
	var hives []model.RelatedHivesResponse
	err := p.db.WithContext(ctx).
		Table("hives").
		Select("document_id as hive_id, name as hive_name").
		Where("deleted_at IS NULL AND document_id IN (?)", hiveIDs).
		Scan(&hives).Error

	if err != nil {
		return nil, err
	}

	// Maintain the order from search results
	hiveMap := make(map[string]model.RelatedHivesResponse)
	for _, hive := range hives {
		hiveMap[hive.HiveID] = hive
	}

	orderedHives := make([]model.RelatedHivesResponse, 0, len(hiveIDs))
	for _, hiveID := range hiveIDs {
		if hive, exists := hiveMap[hiveID]; exists {
			orderedHives = append(orderedHives, hive)
		}
	}

	return orderedHives, nil
}

func (p *PostgresStore) GetRelatedHoneycombs(ctx context.Context, honeycombIDs []string) ([]model.RelatedHoneycombsResponse, error) {
	var honeycombs []model.RelatedHoneycombsResponse

	err := p.db.WithContext(ctx).
		Table("honeycombs").
		Select("document_id as honeycomb_id, name as honeycomb_name").
		Where("deleted_at IS NULL AND document_id IN (?)", honeycombIDs).
		Order("created_at DESC").
		Limit(6).
		Scan(&honeycombs).Error

	if err != nil {
		return nil, err
	}

	// Maintain the order from search results
	honeycombMap := make(map[string]model.RelatedHoneycombsResponse)
	for _, honeycomb := range honeycombs {
		honeycombMap[honeycomb.HoneycombID] = honeycomb
	}

	orderedhoneycombs := make([]model.RelatedHoneycombsResponse, 0, len(honeycombIDs))
	for _, honeycombID := range honeycombIDs {
		if honeycomb, exists := honeycombMap[honeycombID]; exists {
			orderedhoneycombs = append(orderedhoneycombs, honeycomb)
		}
	}

	return honeycombs, nil
}
