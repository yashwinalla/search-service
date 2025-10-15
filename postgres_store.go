package store

import (
	"context"

	search "github.com/hivemindd/search-service/internal/search"
	"gorm.io/gorm"
)

// Ensure PostgresStore implements SearchStore interface
var _ search.SearchStore = (*PostgresStore)(nil)

// PostgresStore embeds gorm type to provide extra methods specific to search-service.
type PostgresStore struct {
	db *gorm.DB
}

func NewPostgresStore(db *gorm.DB) *PostgresStore {
	return &PostgresStore{db: db}
}

func (s *PostgresStore) InTx(ctx context.Context, f search.TxF) error {
	tx := s.db.WithContext(ctx).Begin()
	err := tx.Error
	if err != nil {
		return err
	}
	defer tx.Rollback()
	agg := NewPostgresStore(tx)
	err = f(ctx, agg)
	if err != nil {
		return err
	}
	return tx.Commit().Error
}
