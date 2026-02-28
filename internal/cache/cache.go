package cache

import "sync"

// =====================================================================
// Кэш: district_id → brigade_id
// =====================================================================

// Бригады меняются редко, а заявки летят постоянно.
// Незачем каждый раз ходить в БД за одним и тем же brigade_id.

type BrigadeCache struct {
	mu    sync.RWMutex
	items map[string]int // district_id → brigade_id
}

func New() *BrigadeCache {
	return &BrigadeCache{items: make(map[string]int)}
}

// Get возвращает brigade_id из кэша. Если нет — вызывает loader, кэширует результат.
// Кэш ничего не знает про БД — только map + мьютекс.
// Откуда брать данные при промахе — решает вызывающий код.
func (c *BrigadeCache) Get(districtID string, loader func(string) (int, error)) (int, error) {
	c.mu.RLock()
	if id, ok := c.items[districtID]; ok {
		c.mu.RUnlock()
		return id, nil // cache hit
	}
	c.mu.RUnlock()

	// cache miss — вызываем loader
	brigadeID, err := loader(districtID)
	if err != nil {
		return 0, err
	}

	c.mu.Lock()
	c.items[districtID] = brigadeID
	c.mu.Unlock()

	return brigadeID, nil
}

// Invalidate сбрасывает кэш. Вызываем при ребалансе в Setup(),
// потому что после ребаланса нам могут прийти заявки из новых районов.
func (c *BrigadeCache) Invalidate() {
	c.mu.Lock()
	c.items = make(map[string]int)
	c.mu.Unlock()
}
