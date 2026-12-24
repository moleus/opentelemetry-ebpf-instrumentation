// load is a Kafka consumer group member or a producer on a Go client. Arguments: library, topic.
package main

import (
	"context"
	"crypto/tls"
	"log"
	"os"
	"time"

	"github.com/IBM/sarama"
	"github.com/segmentio/kafka-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

var broker = "kafka-0.kafka.kafka.svc.cluster.local:9092"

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
	var tlsConfig *tls.Config
	if os.Getenv("TLS") != "" {
		broker, tlsConfig = os.Getenv("BROKER"), &tls.Config{InsecureSkipVerify: true}
	}
	switch lib {
	case "sarama-w":
		cfg := sarama.NewConfig()
		cfg.Version, cfg.ClientID = sarama.V3_6_0_0, lib
		cfg.Producer.Return.Successes = true
		if tlsConfig != nil {
			cfg.Net.TLS.Enable, cfg.Net.TLS.Config = true, tlsConfig
		}
		p, err := sarama.NewSyncProducer([]string{broker}, cfg)
		if err != nil {
			log.Fatal(err)
		}
		for range time.Tick(100 * time.Millisecond) {
			if _, _, err := p.SendMessage(&sarama.ProducerMessage{Topic: topic, Value: sarama.StringEncoder("x")}); err != nil {
				log.Print(err)
			}
		}
	case "kafkago-w":
		w := &kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, BatchTimeout: time.Millisecond,
			Transport: &kafka.Transport{ClientID: lib, TLS: tlsConfig}}
		for range time.Tick(100 * time.Millisecond) {
			if err := w.WriteMessages(ctx, kafka.Message{Value: []byte("x")}); err != nil {
				log.Print(err)
			}
		}
	case "sarama":
		cfg := sarama.NewConfig()
		cfg.Version = sarama.V3_6_0_0
		cfg.ClientID = lib
		if tlsConfig != nil {
			cfg.Net.TLS.Enable, cfg.Net.TLS.Config = true, tlsConfig
		}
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
			Dialer: &kafka.Dialer{ClientID: lib, TLS: tlsConfig}})
		for {
			if _, err := r.ReadMessage(ctx); err != nil {
				log.Fatal(err)
			}
		}
	case "franz":
		opts := []kgo.Opt{kgo.SeedBrokers(broker), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.ClientID(lib)}
		if tlsConfig != nil {
			opts = append(opts, kgo.DialTLSConfig(tlsConfig))
		}
		c, err := kgo.NewClient(opts...)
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
