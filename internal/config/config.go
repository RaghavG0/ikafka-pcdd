// Package config loads and validates the shared configuration used by every
// ikafka-pcdd binary. Values come from built-in defaults, then an optional
// YAML file, then IKAFKA_* environment variables (highest priority).
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Config is the root configuration.
type Config struct {
	Kafka    KafkaConfig    `yaml:"kafka"`
	Time     TimeConfig     `yaml:"time"`
	Producer ProducerConfig `yaml:"producer"`
	Topics   TopicsConfig   `yaml:"topics"`
	Log      LogConfig      `yaml:"log"`
}

// KafkaConfig holds client connection settings.
type KafkaConfig struct {
	Brokers  []string `yaml:"brokers"`
	ClientID string   `yaml:"client_id"`
	// DialTimeoutMs bounds a single connection attempt.
	DialTimeoutMs int `yaml:"dial_timeout_ms"`
	// ReadyTimeoutMs bounds how long binaries wait for the broker at start-up.
	ReadyTimeoutMs int `yaml:"ready_timeout_ms"`
}

// TimeConfig defines the experiment clock: slots ("time sequence" in the
// paper) grouped into rounds (the paper's 5-minute cycle).
type TimeConfig struct {
	SlotSeconds   float64 `yaml:"slot_seconds"`
	SlotsPerRound int     `yaml:"slots_per_round"`
}

// ProducerConfig controls the air-quality workload generator.
type ProducerConfig struct {
	EventTypes []string `yaml:"event_types"`
	// RatePerSecond is per event type. 0 means "as fast as possible"
	// (only meaningful together with a fixed event count).
	RatePerSecond float64 `yaml:"rate_per_second"`
	Seed          int64   `yaml:"seed"`
}

// TopicsConfig describes the data topic created by the basic pipeline.
// Retention-class topics are added in later milestones.
type TopicsConfig struct {
	Prefix            string    `yaml:"prefix"`
	Partitions        int32     `yaml:"partitions"`
	ReplicationFactor int16     `yaml:"replication_factor"`
	Default           TopicSpec `yaml:"default"`
}

// TopicSpec is the subset of Kafka topic configuration we manage.
type TopicSpec struct {
	RetentionMs  int64 `yaml:"retention_ms"`
	SegmentMs    int64 `yaml:"segment_ms"`
	SegmentBytes int64 `yaml:"segment_bytes"`
	// RemoteStorage enables Kafka tiered storage (KIP-405) on the topic.
	RemoteStorage bool `yaml:"remote_storage"`
	// LocalRetentionMs is the hot window when RemoteStorage is on
	// (-2 = same as RetentionMs, Kafka's default).
	LocalRetentionMs int64 `yaml:"local_retention_ms"`
}

// LogConfig controls structured logging.
type LogConfig struct {
	Level  string `yaml:"level"`  // debug | info | warn | error
	Format string `yaml:"format"` // json | text
}

// Default returns the faithful-profile defaults (60 s slots, 5-slot rounds,
// the paper's seven air-quality variables).
func Default() Config {
	return Config{
		Kafka: KafkaConfig{
			Brokers:        []string{"localhost:9092"},
			ClientID:       "ikafka",
			DialTimeoutMs:  5000,
			ReadyTimeoutMs: 60000,
		},
		Time: TimeConfig{SlotSeconds: 60, SlotsPerRound: 5},
		Producer: ProducerConfig{
			EventTypes:    []string{"CO", "NO2", "O3", "PM10", "PM2.5", "SO2", "VOC"},
			RatePerSecond: 5,
			Seed:          42,
		},
		Topics: TopicsConfig{
			Prefix:            "ikafka",
			Partitions:        1,
			ReplicationFactor: 1,
			Default: TopicSpec{
				RetentionMs:      24 * 60 * 60 * 1000,
				SegmentMs:        15000,
				SegmentBytes:     1 << 20,
				RemoteStorage:    false,
				LocalRetentionMs: -2,
			},
		},
		Log: LogConfig{Level: "info", Format: "json"},
	}
}

// Load builds a Config from defaults, the YAML file at path (skipped when
// path is empty) and IKAFKA_* environment variables, then validates it.
func Load(path string) (Config, error) {
	cfg := Default()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("read config %q: %w", path, err)
		}
		dec := yaml.NewDecoder(strings.NewReader(string(raw)))
		dec.KnownFields(true)
		if err := dec.Decode(&cfg); err != nil {
			return Config{}, fmt.Errorf("parse config %q: %w", path, err)
		}
	}
	if err := applyEnv(&cfg, os.LookupEnv); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// applyEnv overrides fields from environment variables. lookup is injected so
// tests do not depend on the process environment.
func applyEnv(cfg *Config, lookup func(string) (string, bool)) error {
	if v, ok := lookup("IKAFKA_KAFKA_BROKERS"); ok && v != "" {
		cfg.Kafka.Brokers = splitList(v)
	}
	if v, ok := lookup("IKAFKA_KAFKA_CLIENT_ID"); ok && v != "" {
		cfg.Kafka.ClientID = v
	}
	if v, ok := lookup("IKAFKA_TIME_SLOT_SECONDS"); ok && v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("IKAFKA_TIME_SLOT_SECONDS: %w", err)
		}
		cfg.Time.SlotSeconds = f
	}
	if v, ok := lookup("IKAFKA_PRODUCER_RATE_PER_SECOND"); ok && v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("IKAFKA_PRODUCER_RATE_PER_SECOND: %w", err)
		}
		cfg.Producer.RatePerSecond = f
	}
	if v, ok := lookup("IKAFKA_PRODUCER_SEED"); ok && v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("IKAFKA_PRODUCER_SEED: %w", err)
		}
		cfg.Producer.Seed = n
	}
	if v, ok := lookup("IKAFKA_TOPICS_PREFIX"); ok && v != "" {
		cfg.Topics.Prefix = v
	}
	if v, ok := lookup("IKAFKA_LOG_LEVEL"); ok && v != "" {
		cfg.Log.Level = v
	}
	return nil
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Validate reports every problem found, joined into one error.
func (c Config) Validate() error {
	var errs []error
	if len(c.Kafka.Brokers) == 0 {
		errs = append(errs, errors.New("kafka.brokers: at least one broker is required"))
	}
	if c.Kafka.DialTimeoutMs <= 0 || c.Kafka.ReadyTimeoutMs <= 0 {
		errs = append(errs, errors.New("kafka: dial_timeout_ms and ready_timeout_ms must be > 0"))
	}
	if c.Time.SlotSeconds <= 0 {
		errs = append(errs, errors.New("time.slot_seconds must be > 0"))
	}
	if c.Time.SlotsPerRound < 1 {
		errs = append(errs, errors.New("time.slots_per_round must be >= 1"))
	}
	if len(c.Producer.EventTypes) == 0 {
		errs = append(errs, errors.New("producer.event_types must not be empty"))
	}
	seen := map[string]bool{}
	for _, t := range c.Producer.EventTypes {
		if t == "" || seen[t] {
			errs = append(errs, fmt.Errorf("producer.event_types: empty or duplicate type %q", t))
		}
		seen[t] = true
	}
	if c.Producer.RatePerSecond < 0 {
		errs = append(errs, errors.New("producer.rate_per_second must be >= 0"))
	}
	if c.Topics.Prefix == "" {
		errs = append(errs, errors.New("topics.prefix must not be empty"))
	}
	if c.Topics.Partitions < 1 || c.Topics.ReplicationFactor < 1 {
		errs = append(errs, errors.New("topics: partitions and replication_factor must be >= 1"))
	}
	if err := c.Topics.Default.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("topics.default: %w", err))
	}
	switch c.Log.Level {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Errorf("log.level %q is not one of debug|info|warn|error", c.Log.Level))
	}
	switch c.Log.Format {
	case "json", "text":
	default:
		errs = append(errs, fmt.Errorf("log.format %q is not one of json|text", c.Log.Format))
	}
	return errors.Join(errs...)
}

// MinSegmentBytes is Kafka 4.x's lower bound for segment.bytes (KIP-1030).
const MinSegmentBytes = 1 << 20

// Validate checks a topic spec against Kafka's constraints.
func (s TopicSpec) Validate() error {
	var errs []error
	if s.RetentionMs < -1 || s.RetentionMs == 0 {
		errs = append(errs, errors.New("retention_ms must be -1 (infinite) or > 0"))
	}
	if s.SegmentMs < 1 {
		errs = append(errs, errors.New("segment_ms must be >= 1"))
	}
	if s.SegmentBytes < MinSegmentBytes {
		errs = append(errs, fmt.Errorf("segment_bytes must be >= %d (Kafka 4.x minimum)", MinSegmentBytes))
	}
	if s.LocalRetentionMs < -2 || s.LocalRetentionMs == 0 {
		errs = append(errs, errors.New("local_retention_ms must be -2, -1 or > 0"))
	}
	if !s.RemoteStorage && s.LocalRetentionMs != -2 {
		errs = append(errs, errors.New("local_retention_ms only applies when remote_storage is true; use -2"))
	}
	if s.RemoteStorage && s.RetentionMs > 0 && s.LocalRetentionMs > s.RetentionMs {
		errs = append(errs, errors.New("local_retention_ms must be <= retention_ms"))
	}
	return errors.Join(errs...)
}

// KafkaConfigs renders the spec as Kafka topic configuration entries.
func (s TopicSpec) KafkaConfigs() map[string]string {
	m := map[string]string{
		"cleanup.policy":         "delete",
		"retention.ms":           strconv.FormatInt(s.RetentionMs, 10),
		"segment.ms":             strconv.FormatInt(s.SegmentMs, 10),
		"segment.bytes":          strconv.FormatInt(s.SegmentBytes, 10),
		"message.timestamp.type": "LogAppendTime",
	}
	if s.RemoteStorage {
		m["remote.storage.enable"] = "true"
		m["local.retention.ms"] = strconv.FormatInt(s.LocalRetentionMs, 10)
	}
	return m
}

// SlotDuration returns the slot length as a time.Duration.
func (t TimeConfig) SlotDuration() time.Duration {
	return time.Duration(t.SlotSeconds * float64(time.Second))
}

// DataTopic is the name of the single data topic used by the basic pipeline.
func (c Config) DataTopic() string { return c.Topics.Prefix + ".events.default" }
