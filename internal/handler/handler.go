package handler

import (
	"encoding/json"
	"fmt"
	"log"
	"time"

	"cleaning-orders-consumer/internal"
	"cleaning-orders-consumer/internal/cache"
	"cleaning-orders-consumer/internal/dlq"
	"cleaning-orders-consumer/internal/service"

	"github.com/IBM/sarama"
)

// =====================================================================
// ConsumerGroupHandler — обработка сообщений
// =====================================================================

const (
	backoffMin = 2 * time.Second
	backoffMax = 60 * time.Second
)

type OrderHandler struct {
	service *service.AssignmentService
	dlq     *dlq.DeadLetterQueue
	cache   *cache.BrigadeCache
	backoff time.Duration // exponential backoff при ошибках
}

func New(svc *service.AssignmentService, d *dlq.DeadLetterQueue, c *cache.BrigadeCache) *OrderHandler {
	return &OrderHandler{service: svc, dlq: d, cache: c}
}

// Setup вызывается при старте или ребалансе
//
// Скорость ребаланса зависит от кол-ва партиций и консюмеров.
// Обычно 1-5 секунд. Во время ребаланса ВСЕ консюмеры в группе
// перестают читать — это "stop the world". Поэтому Sticky стратегия
// минимизирует перетасовку и ускоряет ребаланс.
//
// Когда происходит ребаланс:
// 1. Консюмер не отправил heartbeat за session.timeout (дефолт 10с) — брокер считает его мёртвым
// 2. Консюмер слишком долго обрабатывает сообщения и не запрашивает новые (дефолт таймаут 60с) — брокер исключает из группы
// 3. Новый консюмер подключился к группе (добавили реплику в k8s)
// 4. Консюмер отключился (реплика упала, деплой, рестарт)
// 5. Добавились новые партиции в топик
func (h *OrderHandler) Setup(session sarama.ConsumerGroupSession) error {
	log.Printf("ребаланс: получили партиции %v", session.Claims())
	h.cache.Invalidate() // сбрасываем кэш — после ребаланса могут прийти заявки из новых районов

	return nil
}

// Cleanup вызывается перед ребалансом — партиции могут переехать к другому консюмеру.
// Партиции не удаляются, а переназначаются.
//
// В нашем примере закрывать нечего — пишем в БД по одному сообщению.
// В реальном коде тут бы флашили батч-буфер, закрывали gRPC-стримы.
//
// Порядок при ребалансе:
// 1. Cleanup() на старых партициях
// 2. Kafka перераспределяет партиции
// 3. Setup() на новых партициях
// 4. ConsumeClaim() начинает читать
func (h *OrderHandler) Cleanup(_ sarama.ConsumerGroupSession) error {
	log.Println("ребаланс: партиции могут переехать к другому консюмеру")

	return nil
}

// ConsumeClaim — основная логика
func (h *OrderHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	// claim.Messages() — это канал (<-chan *ConsumerMessage).
	// Sarama в фоновых горутинах фетчит из Kafka и кладёт сюда.
	for msg := range claim.Messages() {
		var order internal.CleaningOrder
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			// Poison pill: сообщение битое — не распарсится и с десятой попытки.
			// Если не коммитить — консюмер застрянет на нём навсегда.
			// Отправляем в dead letter topic для разбора, коммитим и идём дальше.
			log.Printf("не удалось распарсить заявку: %v", err)
			h.dlq.Send(msg)
			session.MarkMessage(msg, "")
			session.Commit()

			continue
		}

		// Район определяет бригаду (через партицию)
		// district_id → hash → partition → бригада
		fmt.Printf("Заявка %s | Район: %s | Адрес: %s | Клиент: %s | Приоритет: %s\n",
			order.OrderID, order.DistrictID, order.Address, order.ClientName, order.Priority)

		// Сохраняем в БД, назначаем бригаду
		err := h.service.AssignToBrigade(order)
		if err != nil {
			// БД недоступна или ошибка записи — НЕ коммитим.
			//
			// Это transient-ошибка: сообщение нормальное, инфраструктура сломана.
			// Ретраим с exponential backoff и ждём пока БД вернётся.
			//
			// DLQ (Dead Letter Queue) тут не поможет: если БД лежит час,
			// ВСЕ сообщения улетят в DLQ, а потом их всё равно надо перечитать.
			// DLQ — для битых сообщений (невалидный JSON, неизвестный формат),
			// которые никогда не пройдут сколько ни ретрай.
			//
			// Что происходит дальше:
			// 1. return err → выходим из ConsumeClaim
			// 2. group.Consume() в main() возвращается
			// 3. for-цикл в main() СРАЗУ вызывает group.Consume() заново
			// 4. Оффсет не сдвинулся → читаем с последнего коммита
			// 5. То же сообщение приходит снова — почти мгновенно
			//
			// Вот ради этого мы и выключили автокоммит.
			//
			// Важно: перечитаются ВСЕ сообщения после последнего коммита,
			// не только это одно. Поэтому обработка идемпотентная:
			// UNIQUE(order_id) + ON CONFLICT DO NOTHING — дубль просто не вставится.
			//
			// Когда дубль реально возникает:
			// 1. INSERT в БД прошёл — строка записалась
			// 2. Приложение упало МЕЖДУ INSERT и session.Commit()
			// 3. Оффсет не закоммичен
			// 4. Консюмер перезапустился → читает то же сообщение
			// 5. INSERT снова → а строка уже есть → дубль
			//
			// ON CONFLICT DO NOTHING закрывает именно этот зазор
			// между "записали в БД" и "закоммитили оффсет".
			log.Printf("ошибка назначения бригады: %v, заявка %s будет обработана повторно",
				err, order.OrderID)
			// Exponential backoff: 2с → 4с → 8с → 16с → 32с → 60с (потолок).
			// Защита от rebalance storm: если БД лежит, не долбим в цикле,
			// а всё реже ретраим. При успехе сбрасываем на 2с.
			if h.backoff == 0 {
				h.backoff = backoffMin
			}
			time.Sleep(h.backoff)
			h.backoff *= 2
			if h.backoff > backoffMax {
				h.backoff = backoffMax
			}

			return err
		}

		// Успех — сбрасываем backoff
		h.backoff = 0

		// Всё ок — коммитим
		// MarkMessage помечает сообщение как обработанное
		// Второй параметр — metadata, произвольная строка, сохраняется вместе с оффсетом.
		// Kafka её никак не использует. На практике все пишут пустую строку.
		session.MarkMessage(msg, "")
		session.Commit()
	}

	return nil
}
