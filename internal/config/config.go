// Package config reads runtime settings from the environment. In Kubernetes these come from a
// Secret that External Secrets syncs from AWS Secrets Manager (acme/<env>/<service>).
package config

import (
	"fmt"
	"os"
	"strings"
	"time"
)

type Config struct {
	Service       string
	Version       string
	HTTPAddr      string
	AdminAddr     string // health and metrics; never exposed through the mesh gateway
	DatabaseURL   string
	KafkaBrokers  []string
	KafkaAuth     string // "none" (emulator) or "iam" (MSK)
	ConsumerGroup string
	LogLevel      string
	ShutdownGrace time.Duration
}

func Load(service string) (Config, error) {
	c := Config{
		Service:       service,
		Version:       env("VERSION", "dev"),
		HTTPAddr:      env("HTTP_ADDR", ":8080"),
		AdminAddr:     env("ADMIN_ADDR", ":9090"),
		DatabaseURL:   os.Getenv("DATABASE_URL"),
		KafkaAuth:     env("KAFKA_AUTH", "none"),
		ConsumerGroup: env("KAFKA_CONSUMER_GROUP", service),
		LogLevel:      env("LOG_LEVEL", "info"),
		ShutdownGrace: 20 * time.Second,
	}
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		c.KafkaBrokers = strings.Split(b, ",")
	}

	var missing []string
	if c.DatabaseURL == "" {
		missing = append(missing, "DATABASE_URL")
	}
	if len(c.KafkaBrokers) == 0 {
		missing = append(missing, "KAFKA_BROKERS")
	}
	if len(missing) > 0 {
		return c, fmt.Errorf("missing required environment: %s", strings.Join(missing, ", "))
	}
	if c.KafkaAuth != "none" && c.KafkaAuth != "iam" {
		return c, fmt.Errorf("KAFKA_AUTH must be none or iam, got %q", c.KafkaAuth)
	}
	return c, nil
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
