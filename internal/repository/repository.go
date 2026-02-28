package repository

import (
	"database/sql"
	"fmt"
)

// =====================================================================
// Назначение бригады — слой данных
// =====================================================================

// Бригады привязаны к районам в таблице brigades.
// Таблицы свои для каждой страны — каждая страна в отдельной БД.
//
// CREATE TABLE brigades (
//     id          SERIAL PRIMARY KEY,
//     name        TEXT NOT NULL,
//     district_id TEXT NOT NULL UNIQUE  -- один район = одна бригада
//                                        -- "north", "south", "east", "industrial"
// );
//
// CREATE TABLE assignments (
//     id          SERIAL PRIMARY KEY,
//     order_id    TEXT NOT NULL UNIQUE,  -- идемпотентность: дубль не вставится
//     brigade_id  INT NOT NULL REFERENCES brigades(id),
//     assigned_at TIMESTAMP DEFAULT NOW(),
//     status      TEXT DEFAULT 'active'   -- active, queued, done
// );

// OrderRepository — контракт для работы с БД.
// В тестах подменяем на мок, в проде — Postgres.
type OrderRepository interface {
	FindBrigade(districtID string) (int, error)
	CountActiveAssignments(brigadeID int) (int, error)
	CreateAssignment(orderID string, brigadeID int, status string) error
}

// Postgres — реализация OrderRepository для PostgreSQL.
type Postgres struct {
	db *sql.DB
}

func NewPostgres(db *sql.DB) *Postgres {
	return &Postgres{db: db}
}

// FindBrigade ищет бригаду по району.
// Передаётся в кэш как loader при промахе.
func (r *Postgres) FindBrigade(districtID string) (int, error) {
	var brigadeID int
	err := r.db.QueryRow(
		"SELECT id FROM brigades WHERE district_id = $1",
		districtID,
	).Scan(&brigadeID)
	if err != nil {
		return 0, fmt.Errorf("бригада для района %s не найдена: %w", districtID, err)
	}

	return brigadeID, nil
}

func (r *Postgres) CountActiveAssignments(brigadeID int) (int, error) {
	var count int
	err := r.db.QueryRow(
		"SELECT COUNT(*) FROM assignments WHERE brigade_id = $1 AND status = 'active'",
		brigadeID,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("ошибка проверки лимита: %w", err)
	}

	return count, nil
}

func (r *Postgres) CreateAssignment(orderID string, brigadeID int, status string) error {
	_, err := r.db.Exec(
		`INSERT INTO assignments (order_id, brigade_id, status)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (order_id) DO NOTHING`,
		orderID, brigadeID, status,
	)
	if err != nil {
		return fmt.Errorf("ошибка записи назначения: %w", err)
	}

	return nil
}
