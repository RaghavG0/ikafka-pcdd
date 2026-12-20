package bench

import (
	"os"
	"path/filepath"
	"testing"
)

// The layout below was observed on Kafka 4.4 with the Aiven filesystem
// backend: <root>/<topic>-<topic id>/<partition>/<offset>-<uuid>.{log,indexes,rsm-manifest}.
func TestRemoteBytesMatchesNamespacePrefix(t *testing.T) {
	root := t.TempDir()
	t.Setenv("IKAFKA_REMOTE_DIR", root)
	write := func(rel string, n int) {
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, make([]byte, n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("r1.t.events.c01-TBhZAdN3QtybAnKURHVGdQ/0/00000000000000000000-INBL1.log", 100)
	write("r1.t.events.c01-TBhZAdN3QtybAnKURHVGdQ/0/00000000000000000000-INBL1.indexes", 10)
	write("r1.t.events.default-aWwnhScAS5yo7jbhU9m8yg/0/00000000000000000000-x.log", 50)
	write("r1.b4.events.static-75l12NuOS3GNyfUOjNuilQ/0/00000000000000000000-y.log", 1000)
	f := remoteBytesFunc()
	if f == nil {
		t.Fatal("remote dir not found")
	}
	if got := f("r1.t.events."); got != 160 {
		t.Fatalf("t: got %d want 160", got)
	}
	if got := f("r1.b4.events."); got != 1000 {
		t.Fatalf("b4: got %d want 1000", got)
	}
	if got := f("r2.t.events."); got != 0 {
		t.Fatalf("other run: got %d", got)
	}
}
