package main

import (
	"context"
	"database/sql"
	"log"
	"os"
	"os/signal"
	"time"

	"cleaning-orders-consumer/internal/cache"
	"cleaning-orders-consumer/internal/dlq"
	"cleaning-orders-consumer/internal/handler"
	"cleaning-orders-consumer/internal/repository"
	"cleaning-orders-consumer/internal/service"

	"github.com/IBM/sarama"
	_ "github.com/lib/pq"
)

func main() {
	// =====================================================================
	// Инициализация зависимостей
	// =====================================================================

	// БД
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		log.Fatal("DATABASE_URL не задан")
	}

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		log.Fatalf("ошибка подключения к БД: %v", err)
	}
	defer db.Close()

	// Слои приложения
	repo := repository.NewPostgres(db)
	brigadeCache := cache.New()
	svc := service.New(repo, brigadeCache)

	// Kafka brokers
	brokers := []string{"localhost:9092"}

	// Топик из переменной окружения — один образ, разные страны
	topic := os.Getenv("KAFKA_TOPIC") // cleaning-orders-de, cleaning-orders-jp, ...
	if topic == "" {
		log.Fatal("KAFKA_TOPIC не задан")
	}

	// Dead Letter Queue
	deadLetter := dlq.New(brokers, topic+"-dlq")
	defer deadLetter.Close()

	// =====================================================================
	// Конфигурация Sarama
	// =====================================================================

	config := sarama.NewConfig()

	// --- Ребаланс ---
	// Sticky: при ребалансе переезжают только осиротевшие партиции.
	// Воркеры одинаковые, бригаде без разницы какой pod обрабатывает.
	// Но Sticky = быстрее ребаланс, меньше простой, меньше повторных сообщений.
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategySticky(), // дефолт: Range
	}

	// --- Оффсеты ---
	// OffsetOldest: не пропускаем ни одной заявки.
	// Initial влияет только когда в Kafka нет сохранённого оффсета для этой группы:
	//   1. Первый деплой — такого consumer group id ещё не было
	//   2. Оффсеты протухли — консюмер не работал дольше 7 дней (offsets.retention.minutes)
	//
	// При обычном рестарте контейнера НЕ срабатывает.
	// Оффсеты хранятся в Kafka (топик __consumer_offsets), а не в контейнере.
	// Контейнер перезапустился → тот же consumer group id → Kafka отдаёт сохранённый оффсет.
	//
	// Когда какой:
	//   OffsetOldest — заявки, заказы, платежи (нельзя потерять ни одного)
	//   OffsetNewest — алерты, метрики, логи (интересует только текущее состояние)
	config.Consumer.Offsets.Initial = sarama.OffsetOldest // дефолт: OffsetNewest

	// --- Автокоммит: ВЫКЛЮЧАЕМ ---
	// Заявки — критичные данные. Коммитим только после обработки.
	// Иначе: автокоммит сработал → приложение упало → заявка потеряна → клиент орёт
	//
	// Как именно теряется заявка с автокоммитом:
	// 1. Sarama фетчит сообщение из Kafka
	// 2. Автокоммит срабатывает по таймеру (каждую секунду) — оффсет сдвинулся
	// 3. Мы начинаем обработку: ищем бригаду, пишем в БД...
	// 4. Приложение падает (OOM, kill, паника) до записи в БД
	// 5. Консюмер перезапускается → Kafka отдаёт сохранённый оффсет → это сообщение уже пропущено
	// 6. Заявка потеряна — в БД её нет, в Kafka оффсет уже за ней
	config.Consumer.Offsets.AutoCommit.Enable = false // дефолт: true

	// --- Fetch ---
	// 1 байт: отдавай сразу, как только есть заявка
	// Утром пик, ночью тишина — нам важна скорость, не батчинг
	config.Consumer.Fetch.Min = 1                        // дефолт: 1
	config.Consumer.Fetch.Default = 1048576              // дефолт: 1MB
	config.Consumer.MaxWaitTime = 250 * time.Millisecond // дефолт: 250ms

	// --- Обработка ---
	// 500ms: лезем в базу, ищем бригаду, записываем назначение
	// Дефолтных 100ms не хватит
	//
	// Что будет если не уложимся:
	// 1. Sarama временно перестаёт фетчить новые сообщения для этой партиции (пока медленное сообщение не обработается)
	// 2. Логирует warning "consumer processing time exceeded"
	config.Consumer.MaxProcessingTime = 500 * time.Millisecond // дефолт: 100ms

	// --- Ошибки ---
	// Ошибки транспорта sarama↔Kafka (брокер недоступен, таймаут fetch, ошибка протокола).
	// Не путать с ошибками обработки (json, БД) — те мы сами ловим в ConsumeClaim.
	// По дефолту sarama их молча проглатывает. С true — кладёт в канал group.Errors(),
	// который мы читаем в горутине ниже.
	config.Consumer.Return.Errors = true // дефолт: false

	// --- Сеть ---
	config.Net.DialTimeout = 10 * time.Second  // дефолт: 30s
	config.Net.ReadTimeout = 10 * time.Second  // дефолт: 30s
	config.Net.WriteTimeout = 10 * time.Second // дефолт: 30s

	// =====================================================================
	// Consumer Group
	// =====================================================================

	// "cleaning-crew" — имя группы. Все консюмеры с этим именем делят партиции между собой.
	group, err := sarama.NewConsumerGroup(brokers, "cleaning-crew", config)
	if err != nil {
		log.Fatalf("ошибка создания consumer group: %v", err)
	}
	defer group.Close()

	// Читаем ошибки в отдельной горутине
	go func() {
		for err := range group.Errors() {
			log.Printf("consumer error: %v", err)
		}
	}()

	// Graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		sigchan := make(chan os.Signal, 1)
		signal.Notify(sigchan, os.Interrupt)
		<-sigchan
		cancel()
	}()

	h := handler.New(svc, deadLetter, brigadeCache)

	// Бесконечный цикл: Consume возвращается при ребалансе ИЛИ при ошибке в ConsumeClaim.
	// Если ConsumeClaim вернул ошибку (например, БД упала) — мы сразу вызываем Consume заново.
	// Оффсет не сдвинулся → перечитываем с последнего коммита → retry почти мгновенно.
	//
	// Этот же цикл спасает при кике из группы (Rebalance.Timeout, дефолт 60с в sarama).
	// Если обработка одного сообщения зависла дольше 60с — брокер кикает из группы.
	// group.Consume() возвращается с ошибкой → логируем → цикл идёт на следующую итерацию →
	// group.Consume() переподключается к группе → ребаланс → получает партиции → работает дальше.
	for {
		err := group.Consume(ctx, []string{topic}, h)
		if err != nil {
			log.Printf("ошибка consume: %v", err)
		}
		if ctx.Err() != nil {
			return
		}
	}
}
