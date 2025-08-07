package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
)

const (
	kafkaBroker = "localhost:9093"
	kafkaTopic  = "lark-messages"
	caCertPath  = "../certs/go-client-certs/ca.crt"
	clientCertPath = "../certs/go-client-certs/client.crt"
	clientKeyPath  = "../certs/go-client-certs/client.key"
)

// newKafkaWriter creates a new kafka.Writer with mTLS configuration.
func newKafkaWriter() (*kafka.Writer, error) {
	// Load client cert
	clientCert, err := tls.LoadX509KeyPair(clientCertPath, clientKeyPath)
	if err != nil {
		return nil, fmt.Errorf("could not load client key pair: %w", err)
	}

	// Load CA cert
	caCert, err := os.ReadFile(caCertPath)
	if err != nil {
		return nil, fmt.Errorf("could not read CA certificate: %w", err)
	}
	caCertPool := x509.NewCertPool()
	caCertPool.AppendCertsFromPEM(caCert)

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{clientCert},
		RootCAs:      caCertPool,
	}

	dialer := &kafka.Dialer{
		Timeout:   10 * time.Second,
		DualStack: true,
		TLS:       tlsConfig,
	}

	writer := &kafka.Writer{
		Addr:     kafka.TCP(kafkaBroker),
		Topic:    kafkaTopic,
		Balancer: &kafka.LeastBytes{},
		Transport: &kafka.Transport{
			TLS: tlsConfig,
			Dial: dialer.DialFunc,
		},
	}

	return writer, nil
}

// larkWebhookHandler handles incoming requests from Lark.
func larkWebhookHandler(writer *kafka.Writer) gin.HandlerFunc {
	return func(c *gin.Context) {
		// We can bind the JSON to a struct if we know the format.
		// For now, we'll just treat it as raw data.
		var data interface{}
		if err := c.ShouldBindJSON(&data); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON format"})
			return
		}

		// Marshal the data back to a byte slice to send to Kafka.
		rawBytes, err := c.GetRawData()
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "could not get raw data"})
			return
		}

		// For simplicity, we'll use a nil key. In a real application, you might
		// extract a unique identifier from the data to use as the message key.
		msg := kafka.Message{
			Value: rawBytes,
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		err = writer.WriteMessages(ctx, msg)
		if err != nil {
			log.Printf("Error writing message to Kafka: %v", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to publish message"})
			return
		}

		log.Printf("Successfully published message to topic %s", kafkaTopic)
		c.JSON(http.StatusOK, gin.H{"status": "message published successfully"})
	}
}

func main() {
	log.Println("Starting producer service...")

	kafkaWriter, err := newKafkaWriter()
	if err != nil {
		log.Fatalf("Failed to create Kafka writer: %v", err)
	}
	defer kafkaWriter.Close()

	router := gin.Default()
	router.POST("/webhook/lark", larkWebhookHandler(kafkaWriter))

	log.Println("Server is listening on port 8080...")
	if err := router.Run(":8080"); err != nil {
		log.Fatalf("Failed to run server: %v", err)
	}
}
