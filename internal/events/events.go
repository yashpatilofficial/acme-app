// Package events holds the Kafka contract between acme-api (producer) and acme-worker (consumer)
// and builds franz-go clients for the emulator (plaintext) or MSK (IAM over TLS).
package events

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/aws"
)

const (
	TopicItemCreated = "item.created"
	TopicItemDLQ     = "item.dlq"
	SchemaVersion    = 1
)

// ItemCreated is the event acme-api publishes after an item is committed.
type ItemCreated struct {
	SchemaVersion int       `json:"schema_version"`
	ID            int64     `json:"id"`
	Name          string    `json:"name"`
	Quantity      int       `json:"quantity"`
	CreatedAt     time.Time `json:"created_at"`
	Producer      string    `json:"producer"` // service@version, shows canary traffic end to end
}

var ErrInvalid = errors.New("invalid event")

// Decode parses and validates an ItemCreated payload. Anything that fails goes to the DLQ.
func Decode(b []byte) (ItemCreated, error) {
	var ev ItemCreated
	if err := json.Unmarshal(b, &ev); err != nil {
		return ev, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	var problems []string
	if ev.SchemaVersion != SchemaVersion {
		problems = append(problems, fmt.Sprintf("schema_version %d unsupported", ev.SchemaVersion))
	}
	if ev.ID <= 0 {
		problems = append(problems, "id must be positive")
	}
	if strings.TrimSpace(ev.Name) == "" {
		problems = append(problems, "name is empty")
	}
	if ev.Quantity < 0 {
		problems = append(problems, "quantity is negative")
	}
	if ev.CreatedAt.IsZero() {
		problems = append(problems, "created_at missing")
	}
	if len(problems) > 0 {
		return ev, fmt.Errorf("%w: %s", ErrInvalid, strings.Join(problems, "; "))
	}
	return ev, nil
}

// ClientOptions returns connection options for the configured auth mode.
func ClientOptions(ctx context.Context, brokers []string, auth string) ([]kgo.Opt, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.DialTimeout(10 * time.Second),
		kgo.RequestRetries(5),
	}
	if auth == "iam" {
		awsCfg, err := config.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, fmt.Errorf("aws config for MSK IAM: %w", err)
		}
		opts = append(opts,
			kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}),
			kgo.SASL(aws.ManagedStreamingIAM(func(ctx context.Context) (aws.Auth, error) {
				c, err := awsCfg.Credentials.Retrieve(ctx)
				if err != nil {
					return aws.Auth{}, err
				}
				return aws.Auth{AccessKey: c.AccessKeyID, SecretKey: c.SecretAccessKey, SessionToken: c.SessionToken}, nil
			})),
		)
	}
	return opts, nil
}
