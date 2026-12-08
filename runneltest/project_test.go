package runneltest_test

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/runnelhq/sdk-go/runneltest"
)

// fatalRecorder records Fatalf and ends the goroutine, as testing.T does.
type fatalRecorder struct {
	recorder
	fatal string
}

func (r *fatalRecorder) Fatalf(format string, args ...any) {
	r.fatal = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// An old plugin.yaml (before ADR 0032 of Runnel) is refused with a hint before anything is
// built or started.
func TestNewProjectNeedsPluginFile(t *testing.T) {
	t.Setenv(runneltest.RunnelEnv, "runnel-not-started")
	for _, name := range []string{"plugin.yaml", "Hello.plugin.yaml", "hello.yaml"} {
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, []byte("kind: Plugin\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		r := &fatalRecorder{recorder: recorder{TB: t}}
		done := make(chan struct{})
		go func() {
			defer close(done)
			runneltest.NewProject(r, ".", path)
		}()
		<-done
		if !strings.Contains(r.fatal, "must be named <name>.plugin.yaml, e.g. hello.plugin.yaml") {
			t.Errorf("%s: %q", name, r.fatal)
		}
	}
}
