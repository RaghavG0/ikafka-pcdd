package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDefaultIsValid(t *testing.T) {
	if err := Default().Validate(); err != nil {
		t.Fatalf("default config invalid: %v", err)
	}
	if got := len(Default().Producer.EventTypes); got != 7 {
		t.Fatalf("want the paper's 7 variables, got %d", got)
	}
}

func TestLoadYAMLOverridesDefaults(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "c.yaml")
	yaml := `
kafka:
  brokers: ["k1:9092", "k2:9092"]
time:
  slot_seconds: 15
producer:
  rate_per_second: 2.5
  event_types: ["CO", "PM2.5"]
`
	if err := os.WriteFile(p, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(cfg.Kafka.Brokers, ",") != "k1:9092,k2:9092" {
		t.Errorf("brokers = %v", cfg.Kafka.Brokers)
	}
	if cfg.Time.SlotSeconds != 15 || cfg.Time.SlotsPerRound != 5 {
		t.Errorf("time = %+v (slots_per_round should keep its default)", cfg.Time)
	}
	if cfg.Producer.RatePerSecond != 2.5 || len(cfg.Producer.EventTypes) != 2 {
		t.Errorf("producer = %+v", cfg.Producer)
	}
	if cfg.Producer.Seed != 42 {
		t.Errorf("seed default lost: %d", cfg.Producer.Seed)
	}
}

func TestLoadRejectsUnknownFields(t *testing.T) {
	p := filepath.Join(t.TempDir(), "c.yaml")
	if err := os.WriteFile(p, []byte("kafka:\n  brokerz: [x]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(p); err == nil {
		t.Fatal("expected error for unknown field (typo protection)")
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "nope.yaml")); err == nil {
		t.Fatal("expected error")
	}
}

func TestEnvOverrides(t *testing.T) {
	cfg := Default()
	env := map[string]string{
		"IKAFKA_KAFKA_BROKERS":            " a:1 , b:2 ,",
		"IKAFKA_TIME_SLOT_SECONDS":        "15",
		"IKAFKA_PRODUCER_RATE_PER_SECOND": "10",
		"IKAFKA_PRODUCER_SEED":            "7",
		"IKAFKA_TOPICS_PREFIX":            "exp1",
	}
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	if err := applyEnv(&cfg, lookup); err != nil {
		t.Fatal(err)
	}
	if strings.Join(cfg.Kafka.Brokers, ",") != "a:1,b:2" {
		t.Errorf("brokers = %q", cfg.Kafka.Brokers)
	}
	if cfg.Time.SlotSeconds != 15 || cfg.Producer.RatePerSecond != 10 || cfg.Producer.Seed != 7 {
		t.Errorf("numeric overrides not applied: %+v %+v", cfg.Time, cfg.Producer)
	}
	if cfg.DataTopic() != "exp1.events.default" {
		t.Errorf("topic = %s", cfg.DataTopic())
	}
}

func TestEnvOverrideBadNumber(t *testing.T) {
	cfg := Default()
	lookup := func(k string) (string, bool) {
		if k == "IKAFKA_PRODUCER_SEED" {
			return "abc", true
		}
		return "", false
	}
	if err := applyEnv(&cfg, lookup); err == nil {
		t.Fatal("expected parse error")
	}
}

func TestValidateCollectsErrors(t *testing.T) {
	cfg := Default()
	cfg.Kafka.Brokers = nil
	cfg.Time.SlotSeconds = 0
	cfg.Producer.EventTypes = []string{"CO", "CO"}
	cfg.Log.Level = "loud"
	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{"kafka.brokers", "slot_seconds", "duplicate", "log.level"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q missing %q", err, want)
		}
	}
}

func TestTopicSpecValidate(t *testing.T) {
	ok := TopicSpec{RetentionMs: 60000, SegmentMs: 1000, SegmentBytes: MinSegmentBytes, LocalRetentionMs: -2}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid spec rejected: %v", err)
	}
	cases := map[string]TopicSpec{
		"small segment bytes":   {RetentionMs: 60000, SegmentMs: 1000, SegmentBytes: 1000, LocalRetentionMs: -2},
		"zero retention":        {RetentionMs: 0, SegmentMs: 1000, SegmentBytes: MinSegmentBytes, LocalRetentionMs: -2},
		"local without remote":  {RetentionMs: 60000, SegmentMs: 1000, SegmentBytes: MinSegmentBytes, LocalRetentionMs: 1000},
		"local above retention": {RetentionMs: 60000, SegmentMs: 1000, SegmentBytes: MinSegmentBytes, RemoteStorage: true, LocalRetentionMs: 120000},
	}
	for name, s := range cases {
		if err := s.Validate(); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestKafkaConfigs(t *testing.T) {
	s := TopicSpec{RetentionMs: 60000, SegmentMs: 5000, SegmentBytes: MinSegmentBytes, LocalRetentionMs: -2}
	m := s.KafkaConfigs()
	if m["retention.ms"] != "60000" || m["segment.ms"] != "5000" || m["message.timestamp.type"] != "LogAppendTime" {
		t.Errorf("configs = %v", m)
	}
	if _, ok := m["remote.storage.enable"]; ok {
		t.Error("remote storage must not be set when disabled")
	}
	s.RemoteStorage, s.LocalRetentionMs = true, 10000
	m = s.KafkaConfigs()
	if m["remote.storage.enable"] != "true" || m["local.retention.ms"] != "10000" {
		t.Errorf("tiered configs = %v", m)
	}
}
