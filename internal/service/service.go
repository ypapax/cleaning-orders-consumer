package service

import (
	"log"

	"cleaning-orders-consumer/internal"
	"cleaning-orders-consumer/internal/cache"
	"cleaning-orders-consumer/internal/repository"
)

// =====================================================================
// Назначение бригады — бизнес-логика
// =====================================================================

type AssignmentService struct {
	repo  repository.OrderRepository
	cache *cache.BrigadeCache
}

func New(repo repository.OrderRepository, c *cache.BrigadeCache) *AssignmentService {
	return &AssignmentService{repo: repo, cache: c}
}

func (s *AssignmentService) AssignToBrigade(order internal.CleaningOrder) error {
	// 1. Находим бригаду по району (из кэша или БД)
	brigadeID, err := s.cache.Get(order.DistrictID, s.repo.FindBrigade)
	if err != nil {
		return err
	}

	// 2. Проверяем лимит — не больше 10 активных заявок на бригаду
	activeCount, err := s.repo.CountActiveAssignments(brigadeID)
	if err != nil {
		return err
	}

	if activeCount >= 10 {
		// Бригада перегружена — ставим в очередь ожидания
		err = s.repo.CreateAssignment(order.OrderID, brigadeID, "queued")
		log.Printf("заявка %s — бригада %d перегружена, в очередь", order.OrderID, brigadeID)

		return err
	}

	// 3. Создаём назначение
	err = s.repo.CreateAssignment(order.OrderID, brigadeID, "active")
	if err != nil {
		return err
	}

	// Почему ключ district_id в Kafka важен:
	//
	// Если бы просто INSERT без проверок — разницы нет.
	// Но у нас check-then-act: проверили лимит → вставили.
	//
	// Один консюмер (partition по district_id):
	//   Прочитал count=9 → вставил → стало 10
	//   Прочитал count=10 → лимит → в очередь
	//   Всё последовательно, гонки нет.
	//
	// Два консюмера (RoundRobin или partition по user_id):
	//   Консюмер A: SELECT COUNT → 9
	//   Консюмер B: SELECT COUNT → 9 (параллельно!)
	//   Консюмер A: INSERT → стало 10
	//   Консюмер B: INSERT → стало 11 (лимит пробит!)
	//   Гонка. Бригада перегружена.

	log.Printf("заявка %s назначена бригаде %d (район %s)",
		order.OrderID, brigadeID, order.DistrictID)

	return nil
}
