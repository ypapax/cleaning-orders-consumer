package dlq

import (
	"fmt"
	"log"

	"github.com/IBM/sarama"
)

// =====================================================================
// Dead Letter Topic — битые сообщения отправляем сюда для разбора
// =====================================================================

type DeadLetterQueue struct {
	producer sarama.SyncProducer
	topic    string
}

func New(brokers []string, topic string) *DeadLetterQueue {
	cfg := sarama.NewConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.RequiredAcks = sarama.WaitForAll

	producer, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		log.Fatalf("ошибка создания DLQ producer: %v", err)
	}

	return &DeadLetterQueue{producer: producer, topic: topic}
}

func (d *DeadLetterQueue) Send(msg *sarama.ConsumerMessage) {
	_, _, err := d.producer.SendMessage(&sarama.ProducerMessage{
		Topic: d.topic,
		Key:   sarama.ByteEncoder(msg.Key),
		Value: sarama.ByteEncoder(msg.Value),
		Headers: []sarama.RecordHeader{
			{Key: []byte("original-topic"), Value: []byte(msg.Topic)},
			{Key: []byte("original-partition"), Value: []byte(fmt.Sprintf("%d", msg.Partition))},
			{Key: []byte("original-offset"), Value: []byte(fmt.Sprintf("%d", msg.Offset))},
		},
	})
	if err != nil {
		log.Printf("не удалось отправить в DLQ: %v", err)
	}
}

func (d *DeadLetterQueue) Close() error {
	return d.producer.Close()
}
