package runnel_test

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	runnel "github.com/runnelhq/sdk-go"
	"github.com/runnelhq/sdk-go/runneltest"
)

type copyConfig struct {
	N int `json:"n" doc:"A number"`
}

type emitConfig struct {
	Mode string `json:"mode" doc:"What to emit"`
}

// newEdge has a transform that copies its records (with init and detectFields), an input
// that emits what its mode says and a connection type with a test.
func newEdge(limit *atomic.Int64) *runnel.Plugin {
	p := runnel.New("edge", "1.0.0")
	runnel.AddTransform(p, runnel.Transform[copyConfig]{
		Type: "edge.copy", Label: "Copy", Description: "Passes its records on",
		Run: func(ctx context.Context, s *runnel.Stream, _ copyConfig) error {
			for {
				b, ok, err := s.Next(ctx)
				if err != nil || !ok {
					return err
				}
				if err := s.Emit(ctx, runnel.ToMain, b.Fields, b.Rows); err != nil {
					return err
				}
			}
		},
		Init: func(context.Context, runnel.InitInput, copyConfig) runnel.InitResult { return runnel.InitResult{} },
		DetectFields: func(_ context.Context, _ copyConfig, n int) (runnel.Detection, error) {
			limit.Store(int64(n))
			return runnel.Detection{}, nil
		},
	})
	runnel.AddTransform(p, runnel.Transform[emitConfig]{
		Type: "edge.emit", Category: runnel.CategoryInput, Label: "Emit", Description: "Emits what its mode says",
		Run: func(ctx context.Context, s *runnel.Stream, c emitConfig) error {
			fields := runnel.Fields{{Name: "v", Type: runnel.TypeJSON}}
			var rows [][]any
			switch c.Mode {
			case "float32":
				rows = [][]any{{float32(math.NaN())}}
			case "list":
				rows = [][]any{{[]any{1.0, math.Inf(-1)}}}
			case "split": // the first half alone is too large for a message
				rows = [][]any{{strings.Repeat("x", 17<<20)}, {"small"}}
			default:
				rows = [][]any{{"one"}}
			}
			return s.Emit(ctx, runnel.ToMain, fields, rows)
		},
	})
	runnel.AddTransform(p, runnel.Transform[struct{}]{
		Type: "edge.stall", Label: "Stall", Description: "Reads nothing until the stream ends",
		Run: func(ctx context.Context, _ *runnel.Stream, _ struct{}) error {
			<-ctx.Done()
			return ctx.Err()
		},
	})
	runnel.AddConnectionType(p, runnel.ConnectionType[demoConn]{
		Type: "edge", Label: "Edge", Description: "A service",
		Test: func(context.Context, demoConn) (runnel.TestResult, error) { return runnel.TestResult{OK: true}, nil },
	})
	return p
}

// readID reads until the answer to the request with the id.
func (c *pipeConn) readID(id int) map[string]any {
	c.t.Helper()
	for {
		if m := c.read(); m["id"] == float64(id) {
			return m
		}
	}
}

func errorOf(m map[string]any) (code float64, message string) {
	e, _ := m["error"].(map[string]any)
	code, _ = e["code"].(float64)
	message, _ = e["message"].(string)
	return code, message
}

// closedError returns the error of transform.closed, empty if the stream succeeded.
func closedError(m map[string]any) string {
	params, _ := m["params"].(map[string]any)
	e, _ := params["error"].(map[string]any)
	msg, _ := e["message"].(string)
	return msg
}

func TestInvalidParameters(t *testing.T) {
	c := servePipe(t, newEdge(new(atomic.Int64)))
	c.write(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`)
	c.readID(1)
	for i, method := range []string{"transform.open", "transform.init", "transform.detectFields", "connection.test"} {
		id := 10 + i
		c.write(`{"jsonrpc":"2.0","id":` + itoa(id) + `,"method":"` + method + `","params":[1]}`)
		code, msg := errorOf(c.readID(id))
		if code != -32602 || msg != "invalid parameters of "+method {
			t.Errorf("%s: error %v %q", method, code, msg)
		}
	}
	c.close()
}

func itoa(n int) string { b, _ := json.Marshal(n); return string(b) }

// Serve ends when its context ends, even while Runnel keeps stdin open.
func TestServeEndsWithContext(t *testing.T) {
	in, w := io.Pipe()
	defer func() { _ = w.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- newEdge(new(atomic.Int64)).Serve(ctx, in, io.Discard, io.Discard) }()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Serve = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not end with its context")
	}
}

// Messages of Runnel that do not fit the protocol must not stop the plugin: an answer to
// nothing and batches of unknown streams are ignored, a message without method is an error.
func TestStrayMessages(t *testing.T) {
	c := servePipe(t, newEdge(new(atomic.Int64)))
	c.write(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`)
	c.readID(1)
	c.write(`{"jsonrpc":"2.0","id":7,"result":{}}`)
	c.write(`{"jsonrpc":"2.0","method":"transform.batch","params":{"stream":99,"fields":[],"rows":[[]]}}`)
	c.write(`{"jsonrpc":"2.0","method":"transform.batch","params":"stream"}`)
	c.write(`{"jsonrpc":"2.0","method":"$/cancelRequest","params":"x"}`)
	c.write(`{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":1.5}}`)
	c.write(`{"jsonrpc":"2.0","params":{}}`)
	m := c.read()
	if code, msg := errorOf(m); m["id"] != nil || code != -32600 || msg != "message without method" {
		t.Errorf("message without method: %v", m)
	}
	c.write(`{"jsonrpc":"2.0","id":2,"method":"describe","params":{}}`)
	if m := c.read(); m["id"] != float64(2) || m["result"] == nil {
		t.Errorf("describe after stray messages: %v", m)
	}
	c.close()
}

func TestStreamOpenTwice(t *testing.T) {
	c := servePipe(t, newEdge(new(atomic.Int64)))
	c.write(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`)
	c.readID(1)
	open := `,"method":"transform.open","params":{"stream":1,"type":"edge.copy","config":{},"emitWindow":4}}`
	c.write(`{"jsonrpc":"2.0","id":2` + open)
	c.readID(2)
	c.write(`{"jsonrpc":"2.0","id":3` + open)
	if code, msg := errorOf(c.readID(3)); code != -32602 || msg != "stream 1 is open already" {
		t.Errorf("second open: %v %q", code, msg)
	}
	// The first stream still works.
	c.write(`{"jsonrpc":"2.0","method":"transform.end","params":{"stream":1}}`)
	if msg := closedError(c.readMethod("transform.closed")); msg != "" {
		t.Errorf("first stream: %s", msg)
	}
	c.close()
}

func TestStreamInvalidBatch(t *testing.T) {
	for name, tc := range map[string]struct{ batch, want string }{
		"fields":   {`{"stream":1,"fields":5,"rows":[]}`, "invalid transform.batch: "},
		"row":      {`{"stream":1,"fields":[{"name":"a"}],"rows":[5]}`, "row 1 of a batch: "},
		"datetime": {`{"stream":1,"fields":[{"name":"at","type":"datetime"}],"rows":[["noon"]]}`, `row 1 of a batch: field "at": "noon" is not a date and time (RFC 3339)`},
	} {
		t.Run(name, func(t *testing.T) {
			c := servePipe(t, newEdge(new(atomic.Int64)))
			c.write(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`)
			c.readID(1)
			c.write(`{"jsonrpc":"2.0","id":2,"method":"transform.open","params":{"stream":1,"type":"edge.copy","config":{},"emitWindow":4}}`)
			c.readID(2)
			c.write(`{"jsonrpc":"2.0","method":"transform.batch","params":` + tc.batch + `}`)
			if msg := closedError(c.readMethod("transform.closed")); !strings.HasPrefix(msg, tc.want) {
				t.Errorf("closed with %q, want %q", msg, tc.want)
			}
			c.close()
		})
	}
}

// An input that waits for a credit of Runnel ends with the error of the protocol when the
// stream breaks meanwhile (here: more batches than the window), and batches after that
// are ignored.
func TestEmitWaitingWhenStreamBreaks(t *testing.T) {
	c := servePipe(t, newEdge(new(atomic.Int64)))
	c.write(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`)
	c.readID(1)
	c.write(`{"jsonrpc":"2.0","id":2,"method":"transform.open","params":{"stream":1,"type":"edge.emit","config":{},"emitWindow":0}}`)
	c.readID(2)
	for range runnel.StreamWindow + 2 {
		c.write(`{"jsonrpc":"2.0","method":"transform.batch","params":{"stream":1,"fields":[],"rows":[[]]}}`)
	}
	want := "more than 4 batches arrived from Runnel without waiting for $/ack; the records cannot be processed completely"
	if msg := closedError(c.readMethod("transform.closed")); msg != want {
		t.Errorf("closed with %q", msg)
	}
	c.close()
}

// Nothing may follow transform.end: a second end or a batch after it ends the stream with
// an error instead of losing the batch silently, also when the buffer is full.
func TestStreamAfterEnd(t *testing.T) {
	batch := `{"jsonrpc":"2.0","method":"transform.batch","params":{"stream":1,"fields":[],"rows":[[]]}}`
	end := `{"jsonrpc":"2.0","method":"transform.end","params":{"stream":1}}`
	full := strings.Repeat(batch+"\n", runnel.StreamWindow)
	for name, tc := range map[string]struct{ lines, want string }{
		"end twice":                  {end + "\n" + end, "transform.end arrived twice from Runnel"},
		"end twice with full buffer": {full + end + "\n" + end, "transform.end arrived twice from Runnel"},
		"batch after end":            {end + "\n" + batch, "transform.batch arrived from Runnel after transform.end; its records cannot be processed"},
	} {
		t.Run(name, func(t *testing.T) {
			c := servePipe(t, newEdge(new(atomic.Int64)))
			c.write(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`)
			c.readID(1)
			c.write(`{"jsonrpc":"2.0","id":2,"method":"transform.open","params":{"stream":1,"type":"edge.stall","config":{},"emitWindow":4}}`)
			c.readID(2)
			c.write(tc.lines)
			if msg := closedError(c.readMethod("transform.closed")); msg != tc.want {
				t.Errorf("closed with %q, want %q", msg, tc.want)
			}
			c.close()
		})
	}
}

func TestEmitErrors(t *testing.T) {
	c := runneltest.Start(t, newEdge(new(atomic.Int64)))
	for mode, want := range map[string]string{
		"float32": `record 1 for "main", field "v": the value is NaN or infinite`,
		"list":    `record 1 for "main", field "v": the value is NaN or infinite`,
		"split":   `a record for "main" has 17.0 MiB, more than the 16 MiB a message may have`,
	} {
		res, err := c.RunTransform("edge.emit", map[string]any{"mode": mode})
		if err != nil || !strings.HasPrefix(res.Error, want) || len(res.Emits) != 0 {
			t.Errorf("%s: %q, %d emits, %v; want %q", mode, res.Error, len(res.Emits), err, want)
		}
	}
}

func TestDetectFieldsDefaults(t *testing.T) {
	var limit atomic.Int64
	c := runneltest.Start(t, newEdge(&limit))
	// Without limit the plugin reads at most 1000 records; empty lists are [], not null.
	raw, err := c.Call("transform.detectFields", map[string]any{"type": "edge.copy", "config": map[string]any{}})
	if err != nil || string(raw) != `{"source":[],"rows":0,"complete":false,"fields":[]}` || limit.Load() != 1000 {
		t.Errorf("detectFields = %s, %v, limit %d", raw, err, limit.Load())
	}
}

// A configuration that does not fit the struct is an error with the field, for every
// method that decodes one.
func TestConfigurationErrors(t *testing.T) {
	c := runneltest.Start(t, newEdge(new(atomic.Int64)))
	want := `field "n": expected a whole number, got string`
	if _, err := c.DetectFields("edge.copy", map[string]any{"n": "many"}, 10); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("detectFields: %v", err)
	}
	if res, err := c.RunTransform("edge.copy", map[string]any{"n": "many"}); err != nil || res.Error != want {
		t.Errorf("transform: %q, %v", res.Error, err)
	}
	// A failing test is a result with the message, not an error of the protocol.
	for name, conn := range map[string]any{
		"field": map[string]any{"name": "svc", "host": 5},
		"list":  []int{1},
	} {
		raw, err := c.Call("connection.test", map[string]any{"type": "edge", "connection": conn})
		var res runnel.TestResult
		if err == nil {
			err = json.Unmarshal(raw, &res)
		}
		want := map[string]string{"field": `field "host": expected a text, got number`, "list": "configuration: expected a mapping, got array"}[name]
		if err != nil || res.OK || res.Message != want {
			t.Errorf("connection.test with wrong %s: %+v, %v; want %q", name, res, err, want)
		}
	}
}
