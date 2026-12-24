// load is a Kafka consumer group member on a Go client. Arguments: library, topic.
package main

import (
	"context"
	"log"
	"os"

	"github.com/IBM/sarama"
	"github.com/segmentio/kafka-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

const broker = "kafka-0.kafka.kafka.svc.cluster.local:9092"

type handler struct{}

func (handler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (handler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (handler) ConsumeClaim(s sarama.ConsumerGroupSession, c sarama.ConsumerGroupClaim) error {
	for m := range c.Messages() {
		s.MarkMessage(m, "")
	}
	return nil
}

func main() {
	lib, topic := os.Args[1], os.Args[2]
	group, ctx := "group-"+lib, context.Background()
	switch lib {
	case "sarama":
		cfg := sarama.NewConfig()
		cfg.Version = sarama.V3_6_0_0
		cfg.ClientID = lib
		g, err := sarama.NewConsumerGroup([]string{broker}, group, cfg)
		if err != nil {
			log.Fatal(err)
		}
		for {
			if err := g.Consume(ctx, []string{topic}, handler{}); err != nil {
				log.Fatal(err)
			}
		}
	case "kafkago":
		r := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{broker}, GroupID: group, Topic: topic,
			Dialer: &kafka.Dialer{ClientID: lib}})
		for {
			if _, err := r.ReadMessage(ctx); err != nil {
				log.Fatal(err)
			}
		}
	case "franz":
		c, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.ClientID(lib))
		if err != nil {
			log.Fatal(err)
		}
		for {
			c.PollFetches(ctx).EachError(func(_ string, _ int32, err error) { log.Print(err) })
		}
	default:
		log.Fatal("unknown library")
	}
}
