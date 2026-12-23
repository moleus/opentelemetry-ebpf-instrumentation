// kload is a Kafka producer or consumer group member on a Go client, at a constant rate.
// Arguments: library (sarama, kafkago), role (producer, consumer), topic, group.
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log"
	"math/big"
	"net/http"
	"os"
	"time"

	"github.com/IBM/sarama"
	"github.com/segmentio/kafka-go"
)

// broker is the plain broker, or the TLS one named by BROKER.
var broker = "kafka-0.kafka.kafka.svc.cluster.local:9092"

const (
	period = 10 * time.Millisecond // 100 messages per second
)

type handler struct{}

func (handler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (handler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (handler) ConsumeClaim(s sarama.ConsumerGroupSession, c sarama.ConsumerGroupClaim) error {
	for m := range c.Messages() {
		s.MarkMessage(m, "")
	}
	return nil
}

// httpsServer and httpsClient make traffic inside Go TLS.
func httpsServer() {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		log.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(24 * time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{
		Addr:      ":8443",
		Handler:   http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }),
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}},
	}
	log.Fatal(srv.ListenAndServeTLS("", ""))
}

func httpsClient() {
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	for range time.Tick(50 * time.Millisecond) {
		resp, err := client.Get("https://https-server.web:8443/secure")
		if err != nil {
			log.Print(err)
			continue
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
}

func main() {
	if os.Args[1] == "https" {
		if os.Args[2] == "server" {
			httpsServer()
		}
		httpsClient()
		return
	}
	lib, role, topic, group := os.Args[1], os.Args[2], os.Args[3], os.Args[4]
	ctx := context.Background()
	value := make([]byte, 512)

	cfg := sarama.NewConfig()
	cfg.Version = sarama.V3_6_0_0
	cfg.ClientID = lib + "-" + role
	cfg.Producer.Return.Successes = true
	var tlsConfig *tls.Config
	if b := os.Getenv("BROKER"); b != "" {
		broker = b
		tlsConfig = &tls.Config{InsecureSkipVerify: true}
		cfg.Net.TLS.Enable, cfg.Net.TLS.Config = true, tlsConfig
	}

	switch lib + " " + role {
	case "sarama producer":
		p, err := sarama.NewSyncProducer([]string{broker}, cfg)
		if err != nil {
			log.Fatal(err)
		}
		for range time.Tick(period) {
			if _, _, err := p.SendMessage(&sarama.ProducerMessage{Topic: topic, Value: sarama.ByteEncoder(value)}); err != nil {
				log.Print(err)
			}
		}
	case "sarama consumer":
		g, err := sarama.NewConsumerGroup([]string{broker}, group, cfg)
		if err != nil {
			log.Fatal(err)
		}
		for {
			if err := g.Consume(ctx, []string{topic}, handler{}); err != nil {
				log.Fatal(err)
			}
		}
	case "kafkago producer":
		w := &kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, BatchTimeout: time.Millisecond, AllowAutoTopicCreation: true}
		if tlsConfig != nil {
			w.Transport = &kafka.Transport{TLS: tlsConfig}
		}
		for range time.Tick(period) {
			if err := w.WriteMessages(ctx, kafka.Message{Value: value}); err != nil {
				log.Print(err)
			}
		}
	case "kafkago consumer":
		rc := kafka.ReaderConfig{Brokers: []string{broker}, GroupID: group, Topic: topic, MaxWait: 500 * time.Millisecond}
		if tlsConfig != nil {
			rc.Dialer = &kafka.Dialer{Timeout: 10 * time.Second, TLS: tlsConfig}
		}
		r := kafka.NewReader(rc)
		for {
			if _, err := r.ReadMessage(ctx); err != nil {
				log.Fatal(err)
			}
		}
	default:
		log.Fatal("unknown mode")
	}
}
