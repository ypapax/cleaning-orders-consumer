package internal

// Заявка на очистку колодца
type CleaningOrder struct {
	OrderID    string `json:"order_id"`
	DistrictID string `json:"district_id"` // ключ партиционирования
	Address    string `json:"address"`
	ClientName string `json:"client_name"`
	Priority   string `json:"priority"` // "normal", "urgent"
}
