package config

type Config struct {
	DatabaseURI   string   `envconfig:"DATABASE_URI" required:"true"`
	Firebase      Firebase `envconfig:"FIREBASE" required:"true"`
	GCSBucketName string   `envconfig:"GCS_BUCKET_NAME" required:"true"`
	Rabbit        Rabbit   `envconfig:"RABBIT" required:"true"`
	SentryDSN     string   `envconfig:"SENTRY_DSN" required:"true"`
	ServerPort    string   `envconfig:"SEARCH_SERVICE_SERVER_PORT" required:"true"`
	OTLPEndpoint  string   `envconfig:"OTLP_TRACES_ENDPOINT" required:"false"`
	WebAppURL     string   `envconfig:"WEB_APP_URL" required:"true"`
	OpenAIAPIKey  string   `envconfig:"OPENAI_API_KEY" required:"true"`
}

type Firebase struct {
	PrivateKey string `envconfig:"PRIVATE_KEY" required:"true"`
	ProjectID  string `envconfig:"PROJECT_ID" required:"true"`
}

type Rabbit struct {
	URI                    string `envconfig:"URI" required:"true"`
	UserProfileEventsQueue string `envconfig:"SEARCH_USER_PROFILE_EVENTS" required:"true"`
	PostProfileEventsQueue string `envconfig:"SEARCH_POST_PROFILE_EVENTS" required:"true"`
	HiveEventsQueue        string `envconfig:"HIVE_EVENTS_QUEUE" required:"true"`
	HoneycombEventsQueue   string `envconfig:"HONEYCOMB_EVENTS_QUEUE" required:"true"`
}
