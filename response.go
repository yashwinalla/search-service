package model

import (
	"time"

	honeycombModel "github.com/hivemindd/kit/honeycomb/model"
	"github.com/lib/pq"
)

type PostResponse struct {
	DocumentID          string
	PostType            PostType
	Title               string
	Description         string
	DescriptionMediaRaw string   `json:"-" gorm:"column:description_media"`
	DescriptionMedia    []string `json:"-" gorm:"-"`
	HoneyCombs          []honeycombModel.Honeycomb
	CreatedAt           time.Time

	HiveID   *string //only for hive posts
	HiveName *string //only for hive posts

	AuthorID *string        //only for expert posts
	Author   *ExpertProfile //only for expert posts

	IsFollowing   bool
	IsCreator     bool
	IsLiked       bool
	IsSaved       bool
	LikesCount    int
	CommentsCount int
}

type ExpertProfile struct {
	AuthorID  string
	FirstName string
	LastName  string
	Username  string
	Avatar    string
}

type BasicInfo struct {
	FirstName string
	LastName  string
	Username  string
	Avatar    string
}

type RelatedExpertResponse struct {
	ExpertID     string
	FirstName    string
	LastName     string
	Username     string
	Avatar       string
	City         string
	Country      string
	Bio          string
	IsFollowing  bool
	IsOwnProfile bool
}

type RelatedHivesResponse struct {
	HiveID   string
	HiveName string
}

type RelatedHoneycombsResponse struct {
	HoneycombID   string
	HoneycombName string
}

type UserShortResponse struct {
	UserID    string
	FirstName string
	LastName  string
	Username  string
}

type OnboardingStatus string

const (
	VerifiedOnboardingStatus OnboardingStatus = "verified"
	EngagedOnboardingStatus  OnboardingStatus = "engaged"
)

type ExpertResponse struct {
	ExpertID         string
	FirstName        string
	LastName         string
	Username         string
	Avatar           string
	Title            string
	Bio              string
	City             string
	Country          string
	Skills           pq.StringArray `gorm:"type:text[]" json:"skills"`
	OnboardingStatus OnboardingStatus
	IsAvailable      bool

	IsFollowing  bool
	IsOwnProfile bool
}

type HivesResponse struct {
	HiveID      string
	Name        string
	Avatar      string
	Description string
	MemberCount int
	IsFollowing bool
}

type HoneycombsResponse struct {
	HoneycombID string
	Name        string
	PostCount   int
}

type ExpertShortResponse struct {
	ExpertID string
	BasicInfo
}

type HiveShortResponse struct {
	HiveID string
	Name   string
	Avatar string
}

type SearchResultConsolidated struct {
	Experts    []ExpertShortResponse
	Hives      []HiveShortResponse
	Honeycombs []HoneycombsResponse
}

type Skills struct {
	SkillID   string
	SkillName string
}

type SkillResponse struct {
	SkillID   string
	SkillName string
}

type CityResponse struct {
	CityName string
	Country  string
}
