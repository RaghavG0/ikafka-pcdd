package bench

import (
	"context"
	"encoding/json"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type statusServer struct{ srv *http.Server }

// startStatusServer exposes GET /status (every namespace's policy state) and
// GET /healthz. An empty addr disables it.
func startStatusServer(addr string, nss []*Namespace, log *slog.Logger) *statusServer {
	if addr == "" {
		return &statusServer{}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		out := map[string]any{}
		for _, ns := range nss {
			out[ns.Spec.Name] = ns.Policy.Status()
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
	s := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := s.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Warn("status server", "addr", addr, "err", err)
		}
	}()
	return &statusServer{srv: s}
}

func (s *statusServer) close() {
	if s.srv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.srv.Shutdown(ctx)
	}
}

// RemoteDir is the host path of the cold tier (bind mount of the broker's
// remote storage root). Override with IKAFKA_REMOTE_DIR.
func RemoteDir() string {
	if d := os.Getenv("IKAFKA_REMOTE_DIR"); d != "" {
		return d
	}
	return filepath.Join(".data", "remote")
}

// remoteBytesFunc sums file sizes under the remote root whose top-level
// directory starts with the topic prefix. The tiered-storage plugin stores
// each topic under a "<topic>-<topic id>" directory.
func remoteBytesFunc() func(prefix string) int64 {
	root := RemoteDir()
	if _, err := os.Stat(root); err != nil {
		return nil
	}
	return func(prefix string) int64 {
		var total int64
		_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			rel, _ := filepath.Rel(root, path)
			first := strings.SplitN(rel, string(filepath.Separator), 2)[0]
			if d.IsDir() {
				if rel != "." && !strings.HasPrefix(first, prefix) && !strings.HasPrefix(prefix, first) {
					return filepath.SkipDir
				}
				return nil
			}
			if strings.HasPrefix(first, prefix) {
				if info, err := d.Info(); err == nil {
					total += info.Size()
				}
			}
			return nil
		})
		return total
	}
}
