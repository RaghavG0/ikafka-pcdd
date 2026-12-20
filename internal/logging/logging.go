// Package logging builds the structured slog logger shared by all binaries.
package logging

import (
	"io"
	"log/slog"

	"github.com/RaghavG0/ikafka-pcdd/internal/config"
)

// New returns a JSON or text logger at the configured level, tagged with the
// component name.
func New(w io.Writer, cfg config.LogConfig, component string) *slog.Logger {
	var lvl slog.Level
	switch cfg.Level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	o := &slog.HandlerOptions{Level: lvl}
	var h slog.Handler
	if cfg.Format == "text" {
		h = slog.NewTextHandler(w, o)
	} else {
		h = slog.NewJSONHandler(w, o)
	}
	return slog.New(h).With("component", component)
}
