// Package bench runs experiments: one producer fans every event out to all
// configured namespaces (identical workload), and each namespace has its own
// topics, consumers, monitor and (for adaptive namespaces) controller. All
// data, retention and tiering go through the real Kafka broker.
package bench

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Namespace kinds.
const (
	KindStatic   = "static"   // one topic with fixed retention (B1, B2, B4)
	KindAdaptive = "adaptive" // retention classes + routing (B3, P, T)
)

// NamespaceSpec configures one configuration under test.
type NamespaceSpec struct {
	Name string `yaml:"name"`
	Kind string `yaml:"kind"`
	// Static: retention in slots (>0) or explicit ms (RetentionMs > 0).
	RetentionSlots int   `yaml:"retention_slots"`
	RetentionMs    int64 `yaml:"retention_ms"`
	// Tiered enables Kafka tiered storage on the namespace's topics.
	Tiered bool `yaml:"tiered"`
	// HotSlots is the fixed hot window (local.retention.ms) for static tiered
	// namespaces, in slots.
	HotSlots int `yaml:"hot_slots"`
	// Adaptive options.
	PCDD         bool `yaml:"pcdd"`          // proactive drift detection
	PCDDNovelty  bool `yaml:"pcdd_novelty"`  // out-of-support lookback check (with PCDD)
	AdaptiveTier bool `yaml:"adaptive_tier"` // AHCT hot windows (requires Tiered)
}

// Config is a benchmark/experiment configuration.
type Config struct {
	Name                  string  `yaml:"name"`
	SlotSeconds           float64 `yaml:"slot_seconds"`
	SlotsPerRound         int     `yaml:"slots_per_round"`
	RatePerSecond         float64 `yaml:"rate_per_second"` // per event type
	RequestOffsetFraction float64 `yaml:"request_offset_fraction"`
	SegmentMs             int64   `yaml:"segment_ms"`
	DefaultRetentionMs    int64   `yaml:"default_retention_ms"`
	// DefaultHotSlots is the hot window of the default class in namespaces
	// with adaptive tiering (tiering.md: h_default).
	DefaultHotSlots int `yaml:"default_hot_slots"`
	// Retention classes in slots (ascending).
	ClassesSlots []int `yaml:"classes_slots"`
	MarginSlots  int   `yaml:"margin_slots"`
	// Labels are final this many rounds after production (censoring guard).
	LabelHorizonRounds int     `yaml:"label_horizon_rounds"`
	GateThreshold      float64 `yaml:"gate_threshold"`
	MinValRelevant     int     `yaml:"min_val_relevant"`
	RetrainEveryRounds int     `yaml:"retrain_every_rounds"`
	TrainWindowRounds  int     `yaml:"train_window_rounds"`
	MinTrainRounds     int     `yaml:"min_train_rounds"`
	ValRounds          int     `yaml:"val_rounds"`
	PredictionMaxAge   int     `yaml:"prediction_max_age_rounds"`
	// PCDD parameters.
	ADWINDelta       float64         `yaml:"adwin_delta"`
	ADWINMinEffect   float64         `yaml:"adwin_min_effect"`
	ADWINGraceRounds int             `yaml:"adwin_grace_rounds"`
	NoveltyTolerance float64         `yaml:"novelty_tolerance"` // relative slack on reference max lookback
	PostDriftRounds  int             `yaml:"post_drift_rounds"`
	CooldownRounds   int             `yaml:"cooldown_rounds"`
	HotQuantile      float64         `yaml:"hot_quantile"`
	HotMinSamples    int             `yaml:"hot_min_samples"`
	Python           string          `yaml:"python"`
	AccessLog        bool            `yaml:"access_log"`
	StatusAddr       string          `yaml:"status_addr"`
	Namespaces       []NamespaceSpec `yaml:"namespaces"`
}

// DefaultConfig is the accelerated profile used for the benchmark: 5 s
// slots, 5-slot rounds.
func DefaultConfig() Config {
	return Config{
		Name: "default", SlotSeconds: 5, SlotsPerRound: 5, RatePerSecond: 4, RequestOffsetFraction: 0.1,
		SegmentMs: 1000, DefaultRetentionMs: 24 * 3600 * 1000, DefaultHotSlots: 5,
		ClassesSlots: []int{1, 2, 3, 4, 5, 8, 12, 16, 24}, MarginSlots: 1,
		LabelHorizonRounds: 4, GateThreshold: 0.90, MinValRelevant: 20,
		RetrainEveryRounds: 3, TrainWindowRounds: 6, MinTrainRounds: 3, ValRounds: 2, PredictionMaxAge: 6,
		ADWINDelta: 0.002, ADWINMinEffect: 0.1, ADWINGraceRounds: 2, NoveltyTolerance: 0.5,
		PostDriftRounds: 3, CooldownRounds: 1, HotQuantile: 0.9, HotMinSamples: 20,
		Python: ".venv/bin/python", StatusAddr: "127.0.0.1:8088",
	}
}

// LoadConfig reads a YAML file over the defaults.
func LoadConfig(path string) (Config, error) {
	cfg := DefaultConfig()
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	dec := yaml.NewDecoder(strings.NewReader(string(raw)))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("parse %s: %w", path, err)
	}
	return cfg, cfg.Validate()
}

// Slot returns the slot duration.
func (c Config) Slot() time.Duration { return time.Duration(c.SlotSeconds * float64(time.Second)) }

// SlotMs returns the slot length in milliseconds.
func (c Config) SlotMs() int64 { return int64(c.SlotSeconds * 1000) }

// Validate checks the configuration.
func (c Config) Validate() error {
	var errs []error
	if c.SlotSeconds <= 0 || c.SlotsPerRound < 1 || c.RatePerSecond <= 0 {
		errs = append(errs, errors.New("slot_seconds, slots_per_round and rate_per_second must be positive"))
	}
	if c.SegmentMs < 1 {
		errs = append(errs, errors.New("segment_ms must be >= 1"))
	}
	for i := 1; i < len(c.ClassesSlots); i++ {
		if c.ClassesSlots[i] <= c.ClassesSlots[i-1] {
			errs = append(errs, errors.New("classes_slots must be strictly ascending"))
		}
	}
	if len(c.ClassesSlots) == 0 || c.ClassesSlots[0] < 1 {
		errs = append(errs, errors.New("classes_slots must be non-empty and >= 1"))
	}
	if c.GateThreshold <= 0 || c.GateThreshold > 1 {
		errs = append(errs, errors.New("gate_threshold must be in (0,1]"))
	}
	if c.HotQuantile <= 0 || c.HotQuantile > 1 {
		errs = append(errs, errors.New("hot_quantile must be in (0,1]"))
	}
	if len(c.Namespaces) == 0 {
		errs = append(errs, errors.New("at least one namespace is required"))
	}
	seen := map[string]bool{}
	for _, n := range c.Namespaces {
		if n.Name == "" || seen[n.Name] || strings.ContainsAny(n.Name, "./ ") {
			errs = append(errs, fmt.Errorf("namespace name %q empty, duplicate or contains . / space", n.Name))
		}
		seen[n.Name] = true
		switch n.Kind {
		case KindStatic:
			if n.RetentionSlots <= 0 && n.RetentionMs <= 0 {
				errs = append(errs, fmt.Errorf("%s: static namespace needs retention_slots or retention_ms", n.Name))
			}
			if n.Tiered && n.HotSlots < 1 {
				errs = append(errs, fmt.Errorf("%s: tiered static namespace needs hot_slots >= 1", n.Name))
			}
		case KindAdaptive:
			if n.AdaptiveTier && !n.Tiered {
				errs = append(errs, fmt.Errorf("%s: adaptive_tier requires tiered", n.Name))
			}
			if n.PCDDNovelty && !n.PCDD {
				errs = append(errs, fmt.Errorf("%s: pcdd_novelty requires pcdd", n.Name))
			}
		default:
			errs = append(errs, fmt.Errorf("%s: unknown kind %q", n.Name, n.Kind))
		}
	}
	return errors.Join(errs...)
}

// LongSegmentMs is the segment.ms used for untiered topics whose retention
// is longer than LongRetentionMs (the 24 h baseline and default classes).
// Their segments never expire during a run, so 1 s segments would only cost
// file handles; tiered and short-retention topics keep SegmentMs so that
// expiry and tiering stay slot-accurate.
const (
	LongSegmentMs   = 60_000
	LongRetentionMs = 10 * 60 * 1000
)

// SegmentMsFor returns the segment.ms for a topic.
func (c Config) SegmentMsFor(retentionMs int64, tiered bool) int64 {
	if !tiered && retentionMs > LongRetentionMs {
		return max(c.SegmentMs, LongSegmentMs)
	}
	return c.SegmentMs
}
