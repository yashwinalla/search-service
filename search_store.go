package store

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/hivemindd/search-service/internal/model"
	"gorm.io/gorm/clause"
)

const (
	ErrNoSuchSearchVectorExists = "no such search vector exists"
)

func (p *PostgresStore) CreateOrUpdateSearchVector(ctx context.Context, args *model.SearchVector) (uint, error) {
	err := p.db.WithContext(ctx).
		Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "content_type"}, {Name: "content_id"}},
			DoUpdates: clause.AssignmentColumns([]string{"searchable_text", "embedding", "updated_at"}),
		}).
		Create(&args).Error

	if err != nil {
		return 0, err
	}

	return args.ID, nil
}

func (p *PostgresStore) UpdateSearchVectorEmbeddings(ctx context.Context, id uint, embeddings string) error {
	cols := map[string]any{}
	cols["embeddings"] = embeddings

	res := p.db.WithContext(ctx).Model(&model.SearchVector{}).Where("id = ?", id).Updates(cols)
	if res.Error != nil {
		return res.Error
	}
	rowsAffected := res.RowsAffected
	if rowsAffected == 0 {
		return errors.New(ErrNoSuchSearchVectorExists)
	}
	return nil
}

func (p *PostgresStore) SearchHives(ctx context.Context, query string, filter model.HiveSearchFilter, offset int, limit int) (int64, []model.SearchVector, error) {
	var totalSearchResultCount int64
	var searchResults []model.SearchVector

	subQuery := p.db.Table("search_vectors AS sv").
		Select(`
			sv.content_id, 
			sv.content_type, 
			sv.searchable_text,
			COUNT(hm.user_id) AS member_count,
			MAX(sv.created_at) AS created_at,
			COALESCE(
				ts_rank(to_tsvector('english', sv.searchable_text), to_tsquery('english', ?)),
				similarity(sv.searchable_text, ?)
			) AS rank`, buildSafeTSQuery(query), query).
		Joins("JOIN hives h ON h.document_id = sv.content_id").
		Joins("LEFT JOIN hive_members hm ON hm.hive_id = h.id").
		Where("sv.content_type = ?", "hive").
		Where("(to_tsvector('english', sv.searchable_text) @@ to_tsquery('english', ?) OR sv.searchable_text ILIKE '%' || ? || '%')", buildSafeTSQuery(query), query).
		Group("sv.content_id, sv.content_type, sv.searchable_text")

	if filter.MinMembers != nil && filter.MaxMembers != nil {
		subQuery = subQuery.Having("COUNT(hm.user_id) BETWEEN ? AND ?", filter.MinMembers, filter.MaxMembers)
	}

	if err := subQuery.Count(&totalSearchResultCount).Error; err != nil {
		return 0, nil, err
	}

	if err := subQuery.
		Order("rank DESC, created_at DESC").
		Offset(offset).
		Limit(limit).
		Scan(&searchResults).Error; err != nil {
		return 0, nil, err
	}

	return totalSearchResultCount, searchResults, nil
}

func (p *PostgresStore) SearchHoneycombs(ctx context.Context, query string, filter model.HoneycombsSearchFilter, offset int, limit int) (int64, []model.SearchVector, error) {
	var totalSearchResultCount int64
	var searchResults []model.SearchVector

	subQuery := p.db.Table("search_vectors AS sv").
		Select(`
			sv.content_id, 
			sv.content_type, 
			sv.searchable_text,
			(COUNT(DISTINCT hhp.post_id) + COUNT(DISTINCT hep.post_id)) AS posts_count,
			MAX(sv.created_at) AS created_at,
			COALESCE(
				ts_rank(to_tsvector('english', sv.searchable_text), to_tsquery('english', ?)),
				similarity(sv.searchable_text, ?)
			) AS rank`, buildSafeTSQuery(query), query).
		Joins("JOIN honeycombs h ON h.document_id = sv.content_id").
		Joins("LEFT JOIN honeycomb_hive_posts hhp ON hhp.honeycomb_id = h.id").
		Joins("LEFT JOIN honeycomb_expert_posts hep ON hep.honeycomb_id = h.id").
		Where("sv.content_type = ?", "honeycomb").
		Where("(to_tsvector('english', sv.searchable_text) @@ to_tsquery('english', ?) OR sv.searchable_text ILIKE '%' || ? || '%')", buildSafeTSQuery(query), query).
		Group("sv.content_id, sv.content_type, sv.searchable_text")

	if filter.MinPosts != nil && filter.MaxPosts != nil {
		subQuery = subQuery.Having("COUNT(DISTINCT hhp.post_id) + COUNT(DISTINCT hep.post_id) BETWEEN ? AND ?", filter.MinPosts, filter.MaxPosts)
	}

	if err := subQuery.Count(&totalSearchResultCount).Error; err != nil {
		return 0, nil, err
	}

	if err := subQuery.
		Order("rank DESC, created_at DESC").
		Offset(offset).
		Limit(limit).
		Scan(&searchResults).Error; err != nil {
		return 0, nil, err
	}

	return totalSearchResultCount, searchResults, nil
}

func (p *PostgresStore) SearchPosts(ctx context.Context, query string, filter model.PostSearchFilter, offset int, limit int) (int64, []model.SearchVector, error) {
	var totalSearchResultCount int64
	var searchResults []model.SearchVector

	subQuery := p.db.Table("search_vectors AS sv").
		Select(`
			sv.content_id, 
			sv.content_type, 
			sv.searchable_text,
			COALESCE(
				ts_rank(to_tsvector('english', sv.searchable_text), to_tsquery('english', ?)),
				similarity(sv.searchable_text, ?)
			) AS rank`, buildSafeTSQuery(query), query).
		Joins("LEFT JOIN posts p ON p.document_id = sv.content_id").
		Joins("LEFT JOIN expert_posts ep ON ep.document_id = sv.content_id").
		Where("sv.content_type in ?", []string{"hive_post", "expert_post"}).
		Where("(to_tsvector('english', sv.searchable_text) @@ to_tsquery('english', ?) OR sv.searchable_text ILIKE '%' || ? || '%')", buildSafeTSQuery(query), query)

	if filter.PostedDate != nil && *filter.PostedDate != "" {
		startDate, endDate := getPostedDateRange(*filter.PostedDate)
		subQuery = subQuery.Where("p.created_at >= ? AND p.created_at <= ?", startDate, endDate)
	}

	if filter.PostType != nil && *filter.PostType != "" {
		switch *filter.PostType {
		case "text":
			subQuery = subQuery.Where(`
				(sv.content_type = 'hive_post' AND p.description_media IS NULL) OR 
					(sv.content_type = 'expert_post' AND ep.description_media IS NULL)`)
		case "image":
			subQuery = subQuery.Where(`
				(sv.content_type = 'hive_post' AND p.description_media IS NOT NULL) OR 
					(sv.content_type = 'expert_post' AND ep.description_media IS NOT NULL)`)
		}
	}

	if filter.PostedIn != nil && len(*filter.PostedIn) > 0 {
		hiveSubQuery := p.db.Table("hives").Select("id").Where("document_id IN ?", *filter.PostedIn)
		subQuery = subQuery.Where("(sv.content_type = 'hive_post' AND p.hive_id IN (?))", hiveSubQuery)
	}

	if filter.PostedBy != nil && len(*filter.PostedBy) > 0 {
		expertPostSubQuery := p.db.Table("expert_posts").Select("id").Where("document_id IN ?", *filter.PostedBy)
		subQuery = subQuery.Where(`
			(sv.content_type = 'hive_post' AND p.author_id IN (?)) OR 
				(sv.content_type = 'expert_post' AND ep.author_id IN (?))`, *filter.PostedBy, expertPostSubQuery)
	}

	if filter.Honeycombs != nil && len(*filter.Honeycombs) > 0 {
		honeycombSubQuery := p.db.Table("honeycombs").
			Select("id").
			Where("document_id IN ?", *filter.Honeycombs)

		honeycombHivePostSubQuery := p.db.Table("honeycomb_hive_posts").
			Select("post_id").
			Where("honeycomb_id IN (?)", honeycombSubQuery)

		honeycombExpertPostSubQuery := p.db.Table("honeycomb_expert_posts").
			Select("post_id").
			Where("honeycomb_id IN (?)", honeycombSubQuery)

		subQuery = subQuery.Where(`
			(sv.content_type = 'hive_post' AND p.document_id IN (?)) OR
				(sv.content_type = 'expert_post' AND ep.document_id IN (?))`,
			honeycombHivePostSubQuery, honeycombExpertPostSubQuery)
	}

	if err := subQuery.Count(&totalSearchResultCount).Error; err != nil {
		return 0, nil, err
	}

	if err := subQuery.
		Order("rank DESC, sv.created_at DESC").
		Offset(offset).
		Limit(limit).
		Scan(&searchResults).Error; err != nil {
		return 0, nil, err
	}

	return totalSearchResultCount, searchResults, nil
}

func (p *PostgresStore) GetHivesForSearchedPosts(ctx context.Context, query string, hiveName *string, offset int, limit int) ([]model.RelatedHivesResponse, error) {
	var hives []model.RelatedHivesResponse

	// Get distinct hives from matching posts with ranking
	hivesQuery := p.db.Table("search_vectors AS sv").
		Select(`
			h.document_id as hive_id,
			h.name as hive_name,
			MAX(COALESCE(
				ts_rank(to_tsvector('english', sv.searchable_text), to_tsquery('english', ?)),
				similarity(sv.searchable_text, ?)
			)) AS rank`, buildSafeTSQuery(query), query).
		Joins("LEFT JOIN posts p ON p.document_id = sv.content_id").
		Joins("LEFT JOIN hives h ON p.hive_id = h.id").
		Where("sv.content_type = ?", "hive_post").
		Where("(to_tsvector('english', sv.searchable_text) @@ to_tsquery('english', ?) OR sv.searchable_text ILIKE '%' || ? || '%')", buildSafeTSQuery(query), query).
		Where("h.deleted_at IS NULL")

	if hiveName != nil && *hiveName != "" {
		hivesQuery = hivesQuery.Where("h.name ILIKE ?", "%"+*hiveName+"%")
	}

	err := hivesQuery.
		Group("h.document_id, h.name").
		Order("rank DESC").
		Offset(offset).
		Limit(limit).
		Scan(&hives).Error

	if err != nil {
		return nil, err
	}

	return hives, nil
}

func (p *PostgresStore) GetHoneycombsForSearchedPosts(ctx context.Context, query string, honeycombName *string, offset int, limit int) ([]model.RelatedHoneycombsResponse, error) {
	var honeycombs []model.RelatedHoneycombsResponse

	// Get distinct honeycombs from matching posts with ranking
	honeycombsQuery := p.db.Table("search_vectors AS sv").
		Select(`
			h.document_id as honeycomb_id,
			h.name as honeycomb_name,
			MAX(COALESCE(
				ts_rank(to_tsvector('english', sv.searchable_text), to_tsquery('english', ?)),
				similarity(sv.searchable_text, ?)
			)) AS rank`, buildSafeTSQuery(query), query).
		Joins("LEFT JOIN posts p ON p.document_id = sv.content_id").
		Joins("LEFT JOIN honeycomb_hive_posts hhp ON hhp.post_id = p.document_id").
		Joins("LEFT JOIN honeycombs h ON hhp.honeycomb_id = h.id").
		Where("sv.content_type = ?", "hive_post").
		Where("(to_tsvector('english', sv.searchable_text) @@ to_tsquery('english', ?) OR sv.searchable_text ILIKE '%' || ? || '%')", buildSafeTSQuery(query), query).
		Where("h.deleted_at IS NULL").
		Where("h.document_id IS NOT NULL AND h.document_id != ''").
		Where("h.name IS NOT NULL AND h.name != ''")

	// Also include expert posts associated with honeycombs
	expertPostsQuery := p.db.Table("search_vectors AS sv").
		Select(`
			h.document_id as honeycomb_id,
			h.name as honeycomb_name,
			MAX(COALESCE(
				ts_rank(to_tsvector('english', sv.searchable_text), to_tsquery('english', ?)),
				similarity(sv.searchable_text, ?)
			)) AS rank`, buildSafeTSQuery(query), query).
		Joins("LEFT JOIN expert_posts ep ON ep.document_id = sv.content_id").
		Joins("LEFT JOIN honeycomb_expert_posts hep ON hep.post_id = ep.document_id").
		Joins("LEFT JOIN honeycombs h ON hep.honeycomb_id = h.id").
		Where("sv.content_type = ?", "expert_post").
		Where("(to_tsvector('english', sv.searchable_text) @@ to_tsquery('english', ?) OR sv.searchable_text ILIKE '%' || ? || '%')", buildSafeTSQuery(query), query).
		Where("h.deleted_at IS NULL").
		Where("h.document_id IS NOT NULL AND h.document_id != ''").
		Where("h.name IS NOT NULL AND h.name != ''")

	// Combine both queries using UNION
	combinedQuery := p.db.Raw(`
		(?) UNION (?)
	`, honeycombsQuery.Group("h.document_id, h.name"), expertPostsQuery.Group("h.document_id, h.name"))

	// Apply honeycomb name filter if provided
	finalQuery := p.db.Table("(?) as combined", combinedQuery).
		Select("honeycomb_id, honeycomb_name, MAX(rank) as rank").
		Where("honeycomb_id IS NOT NULL AND honeycomb_id != ''").
		Where("honeycomb_name IS NOT NULL AND honeycomb_name != ''")

	if honeycombName != nil && *honeycombName != "" {
		finalQuery = finalQuery.Where("honeycomb_name ILIKE ?", "%"+*honeycombName+"%")
	}

	err := finalQuery.
		Group("honeycomb_id, honeycomb_name").
		Order("rank DESC").
		Offset(offset).
		Limit(limit).
		Scan(&honeycombs).Error

	if err != nil {
		return nil, err
	}

	return honeycombs, nil
}

func (p *PostgresStore) GetExpertsForSearchedPosts(ctx context.Context, query string, expertName *string, offset int, limit int) ([]model.UserShortResponse, error) {
	var experts []model.UserShortResponse

	// Get distinct experts from matching expert posts with ranking
	expertsQuery := p.db.Table("search_vectors AS sv").
		Select(`
			e.user_id,
			e.first_name,
			e.last_name,
			e.username,
			MAX(COALESCE(
				ts_rank(to_tsvector('english', sv.searchable_text), to_tsquery('english', ?)),
				similarity(sv.searchable_text, ?)
			)) AS rank`, buildSafeTSQuery(query), query).
		Joins("LEFT JOIN expert_posts ep ON ep.document_id = sv.content_id").
		Joins("LEFT JOIN experts e ON ep.author_id = e.id").
		Where("sv.content_type = ?", "expert_post").
		Where("(to_tsvector('english', sv.searchable_text) @@ to_tsquery('english', ?) OR sv.searchable_text ILIKE '%' || ? || '%')", buildSafeTSQuery(query), query).
		Where("e.deleted_at IS NULL")

	// Add expert name filter if provided
	if expertName != nil && *expertName != "" {
		expertsQuery = expertsQuery.Where(`
			(COALESCE(e.first_name, '') != '' AND e.first_name ILIKE ?) OR 
			(COALESCE(e.first_name, '') = '' AND e.username ILIKE ?)
		`, "%"+*expertName+"%", "%"+*expertName+"%")
	}

	err := expertsQuery.
		Group("e.user_id, e.first_name, e.last_name, e.username").
		Order("rank DESC").
		Offset(offset).
		Limit(limit).
		Scan(&experts).Error

	if err != nil {
		return nil, err
	}

	return experts, nil
}

func (p *PostgresStore) GetSkillsForSearchedExperts(ctx context.Context, query string, skillName *string, offset int, limit int) ([]model.SkillResponse, error) {
	var skills []model.SkillResponse

	// First, find experts that match the search query
	expertSubQuery := p.db.Table("search_vectors AS sv").
		Select("DISTINCT e.id").
		Joins("JOIN experts e ON e.user_id = sv.content_id").
		Where("sv.content_type = ?", "user_profile").
		Where("(to_tsvector('english', sv.searchable_text) @@ to_tsquery('english', ?) OR sv.searchable_text ILIKE '%' || ? || '%')", buildSafeTSQuery(query), query).
		Where("e.deleted_at IS NULL")

	// Then get skills from those experts
	skillsQuery := p.db.Table("skills s").
		Select("s.document_id as skill_id, s.name as skill_name").
		Where("s.expert_id IN (?)", expertSubQuery).
		Where("s.deleted_at IS NULL").
		Where("s.name IS NOT NULL AND s.name != ''")

	// Add skill name filter if provided
	if skillName != nil && *skillName != "" {
		skillsQuery = skillsQuery.Where("s.name ILIKE ?", "%"+*skillName+"%")
	}

	err := skillsQuery.
		Group("s.document_id, s.name").
		Order("s.name ASC").
		Offset(offset).
		Limit(limit).
		Scan(&skills).Error

	if err != nil {
		return nil, err
	}

	return skills, nil
}

func (p *PostgresStore) GetCitiesForSearchedExperts(ctx context.Context, query string, cityName *string, inUsaOnly *bool, offset int, limit int) ([]string, error) {
	var cities []string

	// First, find experts that match the search query
	expertSubQuery := p.db.Table("search_vectors AS sv").
		Select("DISTINCT e.id").
		Joins("JOIN experts e ON e.user_id = sv.content_id").
		Where("sv.content_type = ?", "user_profile").
		Where("(to_tsvector('english', sv.searchable_text) @@ to_tsquery('english', ?) OR sv.searchable_text ILIKE '%' || ? || '%')", buildSafeTSQuery(query), query).
		Where("e.deleted_at IS NULL")

	// Then get cities from those experts
	citiesQuery := p.db.Table("experts e").
		Select("DISTINCT e.city").
		Where("e.id IN (?)", expertSubQuery).
		Where("e.deleted_at IS NULL").
		Where("e.city IS NOT NULL AND e.city != ''")

	// Add city name filter if provided
	if cityName != nil && *cityName != "" {
		citiesQuery = citiesQuery.Where("e.city ILIKE ?", "%"+*cityName+"%")
	}

	// Add USA-only filter if specified
	if inUsaOnly != nil && *inUsaOnly {
		citiesQuery = citiesQuery.Where("LOWER(e.country) IN ('us', 'usa', 'united states')")
	}

	err := citiesQuery.
		Order("e.city ASC").
		Offset(offset).
		Limit(limit).
		Pluck("city", &cities).Error

	if err != nil {
		return nil, err
	}

	return cities, nil
}

func getPostedDateRange(option string) (time.Time, time.Time) {
	now := time.Now()
	var startDate, endDate time.Time

	switch option {
	case "last 24 hours":
		startDate = now.Add(-24 * time.Hour)
		endDate = now

	case "this week":
		weekday := int(now.Weekday())
		if weekday == 0 {
			weekday = 7
		}
		startDate = time.Date(now.Year(), now.Month(), now.Day()-weekday+1, 0, 0, 0, 0, now.Location())
		endDate = now

	case "this month":
		startDate = time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, now.Location())
		endDate = now

	default:
		startDate = time.Time{}
		endDate = now
	}

	return startDate, endDate
}

func (p *PostgresStore) SearchExperts(ctx context.Context, query string, filter model.ExpertSearchFilter, offset int, limit int) (int64, []model.SearchVector, error) {
	var totalSearchResultCount int64
	var searchResults []model.SearchVector

	subQuery := p.db.Table("search_vectors AS sv").
		Select(`
			sv.content_id, 
			sv.content_type, 
			sv.searchable_text,
			COALESCE(
				ts_rank(to_tsvector('english', sv.searchable_text), to_tsquery('english', ?)),
				similarity(sv.searchable_text, ?)
			) AS rank`, buildSafeTSQuery(query), query).
		Joins("JOIN experts e ON e.user_id = sv.content_id").
		Where("sv.content_type = ?", "user_profile").
		Where("(to_tsvector('english', sv.searchable_text) @@ to_tsquery('english', ?) OR sv.searchable_text ILIKE '%' || ? || '%')", buildSafeTSQuery(query), query)

	if filter.IsUSOnly != nil && *filter.IsUSOnly {
		subQuery = subQuery.Where("lower(e.country) = ?", "usa")
	}

	if filter.Cities != nil && len(*filter.Cities) > 0 {
		subQuery = subQuery.Where("e.city IN (?)", *filter.Cities)
	}

	if filter.AvailabileNow != nil && *filter.AvailabileNow {
		subQuery = subQuery.Where("lower(e.availability) = ?", "available now")
	}

	if filter.VerifiedExpert != nil && *filter.VerifiedExpert {
		subQuery = subQuery.Where("e.first_name != '' AND e.last_name != '' AND e.username != ''")
	}

	if filter.Skills != nil && len(*filter.Skills) > 0 {
		skillsSubQuery := p.db.Table("skills").
			Select("distinct expert_id").
			Where("document_id IN (?)", *filter.Skills)

		subQuery = subQuery.Where("e.id IN (?)", skillsSubQuery)
	}

	if err := subQuery.Count(&totalSearchResultCount).Error; err != nil {
		return 0, nil, err
	}

	if err := subQuery.
		Order("rank DESC, sv.created_at DESC").
		Offset(offset).
		Limit(limit).
		Scan(&searchResults).Error; err != nil {
		return 0, nil, err
	}

	return totalSearchResultCount, searchResults, nil
}

// buildSafeTSQuery builds a PostgreSQL-safe tsquery string for full-text search.
// It sanitizes input, replaces spaces with '&', and appends ':*' for prefix search.
func buildSafeTSQuery(input string) string {
	// Trim leading/trailing spaces
	query := strings.TrimSpace(input)

	// Convert to lowercase (optional, PostgreSQL tsvector is usually lexeme-normalized)
	query = strings.ToLower(query)

	// Remove characters that can break tsquery syntax
	// Allowed: letters, numbers, underscores, spaces, and dashes
	// Disallowed: quotes, colons, pipes, ampersands, parentheses, etc.
	re := regexp.MustCompile(`[^a-z0-9_\s-]+`)
	query = re.ReplaceAllString(query, "")

	// Replace multiple spaces with a single space
	reSpaces := regexp.MustCompile(`\s+`)
	query = reSpaces.ReplaceAllString(query, " ")

	// Replace spaces with '&' for logical AND in tsquery
	query = strings.ReplaceAll(query, " ", " & ")

	// Append prefix search ':*' to match partial words
	if query != "" && !strings.HasSuffix(query, ":*") {
		query += ":*"
	}

	return query
}
