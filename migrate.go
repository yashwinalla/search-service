package store

import (
	"github.com/hivemindd/search-service/internal/model"
	"gorm.io/gorm"
)

func Migrate(db *gorm.DB) error {
	entities := []interface{}{
		&model.SearchVector{},
	}
	for i := range entities {
		err := migrateModel(db, entities[i])
		if err != nil {
			return err
		}
	}

	// Create indexes after table creation
	err := createIndexes(db)
	if err != nil {
		return err
	}

	return nil
}

func migrateModel(db *gorm.DB, dst any) error {
	return db.Migrator().AutoMigrate(dst)
}

func createIndexes(db *gorm.DB) error {
	indexes := []string{
		"CREATE INDEX IF NOT EXISTS idx_content_type ON search_vectors(content_type)",
		"CREATE INDEX IF NOT EXISTS idx_searchable_text ON search_vectors USING GIN(to_tsvector('english', searchable_text))",
		"CREATE INDEX IF NOT EXISTS idx_embedding ON search_vectors USING ivfflat (embedding vector_cosine_ops)",
	}

	for _, indexSQL := range indexes {
		if err := db.Exec(indexSQL).Error; err != nil {
			return err
		}
	}

	return nil
}
