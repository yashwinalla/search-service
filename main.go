package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	firebase "firebase.google.com/go"
	firebaseAuth "firebase.google.com/go/auth"

	"github.com/gin-gonic/gin"
	"github.com/hivemindd/kit/env"
	"github.com/hivemindd/kit/gcs"
	"github.com/hivemindd/kit/honeycomb"
	"github.com/hivemindd/kit/queue"
	"github.com/hivemindd/kit/sentry"
	"github.com/hivemindd/kit/telemetry"
	"github.com/hivemindd/kit/zaplog"
	"github.com/hivemindd/search-service/config"
	"github.com/hivemindd/search-service/handlers"
	"github.com/hivemindd/search-service/internal/consumer"
	"github.com/hivemindd/search-service/internal/embedding"
	"github.com/hivemindd/search-service/internal/search"
	"github.com/hivemindd/search-service/internal/store"

	"google.golang.org/api/option"

	"go.uber.org/zap"
)

const serviceName = "search-service"

func main() {
	// Default environment variable ENV has to be set via Makefile with values: dev, stg, prod.
	environ := os.Getenv("ENV")
	if environ == "" {
		panic("Failed to get environment variable ENV. Make sure it is set.")
	}
	// Used only when local env needs to load secrets from GCP Secret Manager
	env.SetProjectID(os.Getenv("PROJECT_ID"))
	env.SetCredentialsFile(os.Getenv("SECRET_CREDENTIALS_PATH"))

	var conf config.Config
	if err := env.Load(&conf); err != nil {
		panic("Failed to load environment variables:" + err.Error())
	}
	conf.DatabaseURI = strings.Trim(conf.DatabaseURI, "'")
	if !strings.HasPrefix(conf.ServerPort, ":") {
		conf.ServerPort = ":" + conf.ServerPort
	}

	lg := zaplog.Setup(serviceName)
	logger := sentry.AttachLogger(lg, conf.SentryDSN, serviceName)
	defer logger.Sync()

	startService(&conf, logger)
}

func startService(conf *config.Config, logger *zap.Logger) {
	logger.Info("Starting", zap.String("service", serviceName), zap.String("env", string(env.Get())))

	psqlConn, err := connectPostgres(conf.DatabaseURI)
	if err != nil {
		logger.Fatal("Failed to connect to postgres", zap.String("databaseuri", conf.DatabaseURI), zap.Error(err))
	}
	postgresStore := store.NewPostgresStore(psqlConn)

	otlpTracerProvider, otlpShutdown := telemetry.InitTracer(serviceName, conf.OTLPEndpoint, logger)
	defer otlpShutdown()

	gcsClient, err := gcs.NewGCSClientWithDefaultCredentials(context.Background(), conf.GCSBucketName)
	if err != nil {
		logger.Fatal("failed to creat gcs client:", zap.Error(err))
	}

	// Initialize Firebase
	var authClient *firebaseAuth.Client
	opt := option.WithCredentialsJSON([]byte(conf.Firebase.PrivateKey))
	app, err := firebase.NewApp(context.Background(), nil, opt)
	if err != nil {
		logger.Fatal("error initializing Firebase app: ", zap.Error(err))
	}
	authClient, err = app.Auth(context.Background())
	if err != nil {
		logger.Fatal("error initializing Firebase Auth: ", zap.Error(err))
	}

	q := queue.Connect(conf.Rabbit.URI)

	honeycombClient := honeycomb.Connect(conf.DatabaseURI, logger)

	embeddingService := embedding.NewEmbeddingService(conf.OpenAIAPIKey)

	searchService := search.NewSearchService(postgresStore, logger, gcsClient, honeycombClient, conf, authClient, q)

	consumerHandlers := consumer.NewEventHandlers(conf, logger, searchService, embeddingService)
	consumer := consumer.NewConsumer(q, conf, logger, consumerHandlers)

	srv := &handlers.Service{
		ServiceName:    serviceName,
		Config:         conf,
		Logger:         logger,
		TracerProvider: otlpTracerProvider,
		Db:             postgresStore,
		SearchClient:   searchService,
		GCSClient:      gcsClient,
	}

	router, err := handlers.SetupRouter(srv)
	if err != nil {
		logger.Panic("Failed to setup router", zap.Error(err))
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 2)

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		errCh <- listenAndServe(ctx, router, conf.ServerPort, logger)
	}()

	go func() {
		time.Sleep(1 * time.Second)
		defer wg.Done()
		for {
			if err := consumer.Start(ctx); err != nil {
				logger.Error("Consumer failed to start", zap.Error(err))
				time.Sleep(5 * time.Second)
				continue
			}
			break
		}
	}()

	err = <-errCh
	if err != nil {
		logger.Error("Server exited with error", zap.Error(err))
	} else {
		logger.Info("Server exited gracefully")
	}
}

func listenAndServe(ctx context.Context, router *gin.Engine, serverPort string, logger *zap.Logger) error {
	srv := &http.Server{
		Addr:              serverPort,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErrCh := make(chan error, 1)

	go func() {
		logger.Info("Listening on address", zap.String("port", serverPort))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			serverErrCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("Shutting down gracefully")

		ctxShutDown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctxShutDown); err != nil {
			return err
		}

		return nil
	case err := <-serverErrCh:
		return err
	}
}
