// load is a Kafka consumer group member or a producer on a Go client. Arguments: library, topic.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"log"
	"os"
	"strconv"
	"strings"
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

// write sends ten messages per second; with noAck the broker sends no response.
func write(lib, clientID, topic string, noAck bool, value []byte, tlsConfig *tls.Config) {
	switch lib {
	case "sarama":
		cfg := sarama.NewConfig()
		cfg.Version, cfg.ClientID = sarama.V3_6_0_0, clientID
		cfg.Producer.Return.Successes = true
		if noAck {
			cfg.Producer.RequiredAcks = sarama.NoResponse
		}
		if tlsConfig != nil {
			cfg.Net.TLS.Enable, cfg.Net.TLS.Config = true, tlsConfig
		}
		p, err := sarama.NewSyncProducer([]string{broker}, cfg)
		if err != nil {
			log.Fatal(err)
		}
		for range time.Tick(100 * time.Millisecond) {
			if _, _, err := p.SendMessage(&sarama.ProducerMessage{Topic: topic, Value: sarama.ByteEncoder(value)}); err != nil {
				log.Print(err)
			}
		}
	case "kafkago":
		w := &kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, BatchTimeout: time.Millisecond,
			Transport: &kafka.Transport{ClientID: clientID, TLS: tlsConfig}}
		if !noAck {
			w.RequiredAcks = kafka.RequireOne
		}
		for range time.Tick(100 * time.Millisecond) {
			if err := w.WriteMessages(context.Background(), kafka.Message{Value: value}); err != nil {
				log.Print(err)
			}
		}
	}
	log.Fatal("unknown producer")
}

func main() {
	lib, topic := os.Args[1], os.Args[2]
	// The topic as a program gets it from a comma-separated list: a Go string that other bytes follow.
	topic = strings.Split(topic+",next-item-of-the-list-"+strings.Repeat("z", 64), ",")[0]
	topics := []string{topic}
	if len(os.Args) > 3 && !strings.Contains(lib, "-w") {
		topics = append(topics, os.Args[3])
	}
	group, ctx := "group-"+lib, context.Background()
	var tlsConfig *tls.Config
	if os.Getenv("TLS") != "" {
		broker, tlsConfig = os.Getenv("BROKER"), &tls.Config{InsecureSkipVerify: true}
	}
	if name, acks, ok := strings.Cut(lib, "-w"); ok {
		size, err := strconv.Atoi(os.Args[3])
		if err != nil {
			log.Fatal(err)
		}
		write(name, lib, topic, acks == "0", bytes.Repeat([]byte("x"), size), tlsConfig)
	}
	switch lib {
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
			if err := g.Consume(ctx, topics, handler{}); err != nil {
				log.Fatal(err)
			}
		}
	case "kafkago":
		conf := kafka.ReaderConfig{Brokers: []string{broker}, GroupID: group, Topic: topic,
			Dialer: &kafka.Dialer{ClientID: lib, TLS: tlsConfig}}
		if len(topics) > 1 {
			conf.Topic, conf.GroupTopics = "", topics
		}
		r := kafka.NewReader(conf)
		for {
			if _, err := r.ReadMessage(ctx); err != nil {
				log.Fatal(err)
			}
		}
	case "franz":
		opts := []kgo.Opt{kgo.SeedBrokers(broker), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topics...), kgo.ClientID(lib)}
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
