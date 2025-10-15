package model

type PostType string

const (
	ExpertPost      PostType = "expert_post"
	HivePost        PostType = "hive_post"
	InvalidPostType PostType = "invalid_post_type"
)
