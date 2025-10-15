package types

import (
	"context"
)

type UserProfileEvent struct {
	UserID           string `json:"userID"`
	OnboardingStatus string `json:"onboardingStatus"`
	FirstName        string `json:"firstName"`
	LastName         string `json:"lastName"`
	Username         string `json:"username"`
}

type PostEvent struct {
	AuthorID  string `json:"authorID"`
	PostType  string `json:"postType"`
	PostID    string `json:"postID"`
	PostTitle string `json:"postTitle"`
}

type HiveEvent struct {
	HiveID   string `json:"hiveID"`
	HiveName string `json:"hiveName"`
}

type HoneycombEvent struct {
	HoneycombID   string `json:"honeycombID"`
	HoneycombName string `json:"honeycombName"`
}

type ConsumerMessage struct {
	QueueName string
	Body      []byte
}

type ConsumerHandler func(ctx context.Context, message *ConsumerMessage) error

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type RequestBody struct {
	Model    string    `json:"model"`
	Messages []Message `json:"messages"`
}

type ResponseChoice struct {
	Message Message `json:"message"`
}

type ResponseFormat struct {
	Choices []ResponseChoice `json:"choices"`
}
