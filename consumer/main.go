package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

// --- Configuration ---
const (
	kafkaBroker    = "localhost:9093"
	primaryTopic   = "lark-messages"
	dlqTopic       = "lark-messages-dlq"
	consumerGroup  = "lark-consumers"
	dlqConsumerGroup = "lark-dlq-consumers"
	larkWebhookURL = "https://open.larksuite.com/open-apis/bot/v2/hook/YOUR_LARK_WEBHOOK_ID" // IMPORTANT: Replace with your actual Lark webhook URL

	caCertPath     = "../certs/go-client-certs/ca.crt"
	clientCertPath = "../certs/go-client-certs/client.crt"
	clientKeyPath  = "../certs/go-client-certs/client.key"
)

// --- Kafka Setup ---

// newKafkaTLSConfig creates a TLS configuration for mTLS.
func newKafkaTLSConfig() (*tls.Config, error) {
	clientCert, err := tls.LoadX509KeyPair(clientCertPath, clientKeyPath)
	if err != nil {
		return nil, fmt.Errorf("could not load client key pair: %w", err)
	}

	caCert, err := os.ReadFile(caCertPath)
	if err != nil {
		return nil, fmt.Errorf("could not read CA certificate: %w", err)
	}
	caCertPool := x509.NewCertPool()
	caCertPool.AppendCertsFromPEM(caCert)

	return &tls.Config{
		Certificates: []tls.Certificate{clientCert},
		RootCAs:      caCertPool,
	}, nil
}

// newKafkaReader creates a new Kafka reader.
func newKafkaReader(tlsConfig *tls.Config, topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{kafkaBroker},
		Topic:    topic,
		GroupID:  groupID,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
		Dialer: &kafka.Dialer{
			Timeout:   10 * time.Second,
			DualStack: true,
			TLS:       tlsConfig,
		},
	})
}

// newKafkaWriter creates a new Kafka writer for sending to the DLQ.
func newKafkaWriter(tlsConfig *tls.Config) *kafka.Writer {
	return &kafka.Writer{
		Addr:     kafka.TCP(kafkaBroker),
		Topic:    dlqTopic,
		Balancer: &kafka.LeastBytes{},
		Transport: &kafka.Transport{
			TLS: tlsConfig,
		},
	}
}

// --- Main Consumer Logic ---

// processMessage simulates message processing.
// It returns an error if the message contains the word "error".
func processMessage(msg kafka.Message) error {
	log.Printf("Processing message from topic %s, partition %d, offset %d: %s", msg.Topic, msg.Partition, msg.Offset, string(msg.Value))
	if bytes.Contains(bytes.ToLower(msg.Value), []byte("error")) {
		return fmt.Errorf("simulated processing failure for message: %s", string(msg.Value))
	}
	// Simulate successful processing
	time.Sleep(1 * time.Second)
	log.Println("Message processed successfully.")
	return nil
}

// runMainConsumer starts the main consumer loop.
func runMainConsumer(wg *sync.WaitGroup, reader *kafka.Reader, writer *kafka.Writer, shutdown chan struct{}) {
	defer wg.Done()
	log.Println("Starting main consumer...")

	for {
		select {
		case <-shutdown:
			log.Println("Shutting down main consumer...")
			return
		default:
			msg, err := reader.FetchMessage(context.Background())
			if err != nil {
				log.Printf("Could not fetch message: %v", err)
				continue
			}

			if err := processMessage(msg); err != nil {
				log.Printf("Message processing failed: %v. Sending to DLQ.", err)
				dlqMsg := kafka.Message{
					Key:   msg.Key,
					Value: msg.Value,
					Headers: []kafka.Header{
						{Key: "original_topic", Value: []byte(msg.Topic)},
						{Key: "error_string", Value: []byte(err.Error())},
					},
				}
				if err := writer.WriteMessages(context.Background(), dlqMsg); err != nil {
					log.Printf("Failed to write message to DLQ: %v", err)
				}
			}

			if err := reader.CommitMessages(context.Background(), msg); err != nil {
				log.Printf("Failed to commit message: %v", err)
			}
		}
	}
}

// --- DLQ Consumer Logic ---

// sendLarkAlert sends a formatted message to a Lark webhook.
func sendLarkAlert(message kafka.Message) {
	log.Printf("Sending Lark alert for message from DLQ: %s", string(message.Value))

	// Find the original topic and error from headers
	var originalTopic, errorString = "unknown", "unknown"
	for _, h := range message.Headers {
		if h.Key == "original_topic" {
			originalTopic = string(h.Value)
		}
		if h.Key == "error_string" {
			errorString = string(h.Value)
		}
	}

	// Format the Lark message card
	larkMsg := map[string]interface{}{
		"msg_type": "interactive",
		"card": map[string]interface{}{
			"config": map[string]bool{"wide_screen_mode": true},
			"header": map[string]interface{}{
				"title":    map[string]string{"tag": "plain_text", "content": "🚨 Dead-Letter Queue Alert"},
				"template": "red",
			},
			"elements": []interface{}{
				map[string]string{"tag": "div", "text": "A message failed processing and was sent to the Dead-Letter Queue."},
				map[string]interface{}{
					"tag": "div",
					"fields": []interface{}{
						map[string]string{"tag": "lark_md", "content": fmt.Sprintf("**Topic:**\n`%s`", originalTopic)},
						map[string]string{"tag": "lark_md", "content": fmt.Sprintf("**Error:**\n`%s`", errorString)},
					},
				},
				map[string]string{"tag": "hr"},
				map[string]string{"tag": "div", "text": fmt.Sprintf("```\n%s\n```", string(message.Value))},
			},
		},
	}

	payload, _ := json.Marshal(larkMsg)
	resp, err := http.Post(larkWebhookURL, "application/json", bytes.NewBuffer(payload))
	if err != nil {
		log.Printf("Failed to send Lark alert: %v", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Printf("Lark API returned non-200 status: %s", resp.Status)
	} else {
		log.Println("Lark alert sent successfully.")
	}
}

// runDlqConsumer starts the DLQ consumer loop.
func runDlqConsumer(wg *sync.WaitGroup, reader *kafka.Reader, shutdown chan struct{}) {
	defer wg.Done()
	log.Println("Starting DLQ consumer...")

	for {
		select {
		case <-shutdown:
			log.Println("Shutting down DLQ consumer...")
			return
		default:
			msg, err := reader.FetchMessage(context.Background())
			if err != nil {
				log.Printf("DLQ consumer could not fetch message: %v", err)
				continue
			}
			sendLarkAlert(msg)
			if err := reader.CommitMessages(context.Background(), msg); err != nil {
				log.Printf("DLQ consumer failed to commit message: %v", err)
			}
		}
	}
}

// --- Main Application ---
func main() {
	log.Println("Starting consumer service...")

	tlsConfig, err := newKafkaTLSConfig()
	if err != nil {
		log.Fatalf("Failed to create TLS config: %v", err)
	}

	// Create Kafka clients
	mainReader := newKafkaReader(tlsConfig, primaryTopic, consumerGroup)
	dlqWriter := newKafkaWriter(tlsConfig)
	dlqReader := newKafkaReader(tlsConfig, dlqTopic, dlqConsumerGroup)

	defer mainReader.Close()
	defer dlqWriter.Close()
	defer dlqReader.Close()

	// Handle graceful shutdown
	shutdown := make(chan struct{})
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	var wg sync.WaitGroup
	wg.Add(2)

	go runMainConsumer(&wg, mainReader, dlqWriter, shutdown)
	go runDlqConsumer(&wg, dlqReader, shutdown)

	// Wait for shutdown signal
	<-sigchan
	log.Println("Shutdown signal received. Closing consumers...")
	close(shutdown)

	// Wait for goroutines to finish
	wg.Wait()
	log.Println("All consumers shut down gracefully.")
}
