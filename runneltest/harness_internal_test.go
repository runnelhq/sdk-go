package runneltest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	runnel "github.com/runnelhq/sdk-go"
)

// The tests in this file check the checks of the client: a fake plugin breaks the
// protocol on purpose, and a recorder collects what the client reports.

// tb records Errorf and Fatalf instead of failing the test; Fatalf ends the goroutine, as
// testing.T does.
type tb struct {
	testing.TB
	mu     sync.Mutex
	errors []string
	fatal  string
}

func (r *tb) Helper() {}

func (r *tb) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

func (r *tb) Fatalf(format string, args ...any) {
	r.mu.Lock()
	r.fatal = fmt.Sprintf(format, args...)
	r.mu.Unlock()
	runtime.Goexit()
}

// reported reports whether an error or the fatal message contains text.
func (r *tb) reported(text string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if strings.Contains(r.fatal, text) {
		return true
	}
	for _, e := range r.errors {
		if strings.Contains(e, text) {
			return true
		}
	}
	return false
}

func (r *tb) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return fmt.Sprintf("errors %q, fatal %q", r.errors, r.fatal)
}

// request is a message from the client to the fake plugin.
type request struct {
	ID     *int            `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

// answer is the result of a request as one line.
func answer(id int, result string) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"result":%s}`, id, result)
}

// fake is a plugin that answers initialize and shutdown like the SDK and every other
// message with the lines of reply. A reply of nil ends the plugin with the error stop.
type fake struct {
	reply func(m request) []string
	stop  error
	// hold keeps the plugin running after stdin was closed until the channel is closed.
	hold chan struct{}
	// initialize replaces the answer to initialize.
	initialize string
}

func (f *fake) serve(_ context.Context, in io.Reader, out, log io.Writer) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 64<<10), runnel.MaxMessageSize+2)
	write := func(line string) { _, _ = io.WriteString(out, line+"\n") }
	for sc.Scan() {
		var m request
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			return err
		}
		switch {
		case m.Method == "initialize" && f.initialize != "":
			write(answer(*m.ID, f.initialize))
		case m.Method == "initialize":
			write(answer(*m.ID, `{"protocolVersion":1,"encoding":"json","name":"fake","version":"1.0.0","concurrency":4}`))
			_, _ = io.WriteString(log, "INFO started\n")
		case m.Method == "shutdown":
			write(answer(*m.ID, "null"))
		default:
			lines := f.reply(m)
			if lines == nil {
				return f.stop
			}
			for _, l := range lines {
				write(l)
			}
		}
	}
	if f.hold != nil {
		<-f.hold
	}
	return nil
}

// shortTimeout lets the client wait only briefly for the plugin during one test.
func shortTimeout(t *testing.T) {
	old := Timeout
	Timeout = 200 * time.Millisecond
	t.Cleanup(func() { Timeout = old })
}

// openAnswer answers transform.open with lines before the answer.
func openAnswer(m request, before ...string) []string {
	if m.Method != "transform.open" {
		return []string{}
	}
	return append(before, answer(*m.ID, `{"window":4}`))
}

func TestReportsBrokenProtocol(t *testing.T) {
	emit := func(fields string) string {
		return `{"jsonrpc":"2.0","method":"transform.emit","params":{"stream":1,"to":"main"` + fields + `,"rows":[[1]]}}`
	}
	closed := `{"jsonrpc":"2.0","method":"transform.closed","params":{"stream":1}}`
	tooMany := make([]string, EmitWindow+1)
	for i := range tooMany {
		tooMany[i] = emit(`,"fields":[{"name":"n"}]`)
	}
	for name, tc := range map[string]struct {
		reply func(m request) []string
		want  string
	}{
		"not JSON-RPC": {func(m request) []string { return openAnswer(m, "hello", closed) },
			`plugin wrote something other than JSON-RPC on stdout: "hello"`},
		"emit without fields": {func(m request) []string { return openAnswer(m, emit(""), closed) },
			"stream 1: transform.emit without fields"},
		"more emits than credits": {func(m request) []string { return openAnswer(m, append(tooMany, closed)...) },
			"stream 1: more transform.emit than credits"},
		"unknown notification": {func(m request) []string {
			return openAnswer(m, `{"jsonrpc":"2.0","method":"transform.hello","params":{"stream":1}}`, closed)
		}, "unexpected notification transform.hello"},
		"unknown stream": {func(m request) []string {
			return openAnswer(m, `{"jsonrpc":"2.0","method":"transform.emit","params":{"stream":9,"to":"main","rows":[]}}`, closed)
		}, "transform.emit for unknown stream 9"},
		"invalid notification": {func(m request) []string {
			return openAnswer(m, `{"jsonrpc":"2.0","method":"transform.emit","params":{"stream":"one"}}`, closed)
		}, `invalid transform.emit: {"stream":"one"}`},
	} {
		t.Run(name, func(t *testing.T) {
			r := &tb{TB: t}
			c := start(r, (&fake{reply: tc.reply}).serve)
			if _, err := c.RunTransform("fake.t", map[string]any{}); err != nil {
				t.Fatal(err)
			}
			if !r.reported(tc.want) {
				t.Errorf("%s; want %q", r, tc.want)
			}
		})
	}
}

// A plugin that keeps to the credits is not reported, however many emits it sends.
func TestCreditsKept(t *testing.T) {
	r := &tb{TB: t}
	var mu sync.Mutex
	acks := 0
	c := start(r, (&fake{reply: func(m request) []string {
		switch m.Method {
		case "transform.open":
			return []string{answer(*m.ID, `{"window":4}`)}
		case "transform.end":
			lines := make([]string, 0, EmitWindow+1)
			for range EmitWindow {
				lines = append(lines, `{"jsonrpc":"2.0","method":"transform.emit","params":{"stream":1,"to":"main","fields":[],"rows":[[]]}}`)
			}
			return lines
		case "$/ack":
			mu.Lock()
			defer mu.Unlock()
			if acks++; acks == EmitWindow {
				return []string{`{"jsonrpc":"2.0","method":"transform.emit","params":{"stream":1,"to":"main","fields":[],"rows":[[]]}}`,
					`{"jsonrpc":"2.0","method":"transform.closed","params":{"stream":1}}`}
			}
		}
		return []string{}
	}}).serve)
	res, err := c.RunTransform("fake.t", map[string]any{})
	if err != nil || len(res.Emits) != EmitWindow+1 || len(r.errors) != 0 {
		t.Errorf("%d emits, %v, %s", len(res.Emits), err, r)
	}
}

func TestPluginEndsOrHangs(t *testing.T) {
	shortTimeout(t)
	silent := func(request) []string { return []string{} }
	ends := func(m request) []string {
		if m.Method == "action.execute" || m.Method == "transform.open" || m.Method == "transform.end" {
			return nil
		}
		return []string{}
	}
	for name, tc := range map[string]struct {
		reply func(request) []string
		run   func(c *Client) error
		want  string
	}{
		"no answer": {silent, func(c *Client) error { _, err := c.Execute("fake.a", nil); return err },
			"no answer to action.execute within 200ms"},
		"ends during a call": {ends, func(c *Client) error { _, err := c.Execute("fake.a", nil); return err },
			"the plugin ended"},
		"no credits for batches": {func(m request) []string {
			if m.Method == "transform.open" {
				return []string{answer(*m.ID, `{"window":1}`)}
			}
			return []string{}
		}, func(c *Client) error {
			b := runnel.Batch{Fields: runnel.Fields{{Name: "n"}}, Rows: [][]any{{1}}}
			_, err := c.RunTransform("fake.t", nil, b, b)
			return err
		}, "the plugin grants no credits for batches ($/ack)"},
		"no transform.closed": {func(m request) []string { return openAnswer(m) }, func(c *Client) error {
			_, err := c.RunTransform("fake.t", nil)
			return err
		}, "stream 1: no transform.closed within 200ms"},
		"ends during a stream": {func(m request) []string {
			if m.Method == "transform.end" {
				return nil
			}
			return openAnswer(m)
		}, func(c *Client) error {
			_, err := c.RunTransform("fake.t", nil)
			return err
		}, "the plugin ended"},
		"invalid window": {func(m request) []string {
			if m.Method == "transform.open" {
				return []string{answer(*m.ID, `{"window":0}`)}
			}
			return []string{}
		}, func(c *Client) error {
			_, err := c.RunTransform("fake.t", nil)
			return err
		}, "transform.open answered window 0 (1 to 64)"},
	} {
		t.Run(name, func(t *testing.T) {
			c := start(&tb{TB: t}, (&fake{reply: tc.reply}).serve)
			if err := tc.run(c); err == nil || err.Error() != tc.want {
				t.Errorf("error = %v, want %q", err, tc.want)
			}
		})
	}
}

// Error answers of the plugin come back as *Error from every method of the client.
func TestErrorAnswers(t *testing.T) {
	c := start(&tb{TB: t}, (&fake{reply: func(m request) []string {
		return []string{fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"error":{"code":-32000,"message":"no"}}`, *m.ID)}
	}}).serve)
	var out any
	for name, call := range map[string]func() error{
		"Describe":       func() error { _, err := c.Describe(); return err },
		"ExecuteInto":    func() error { return c.ExecuteInto("fake.a", nil, &out) },
		"TestConnection": func() error { _, err := c.TestConnection(map[string]any{"type": "fake"}); return err },
		"Init":           func() error { _, err := c.Init("fake.t", nil, runnel.InitInput{}); return err },
		"DetectFields":   func() error { _, err := c.DetectFields("fake.t", nil, 10); return err },
	} {
		if e, ok := errors.AsType[*Error](call()); !ok || e.Error() != "no (code -32000)" {
			t.Errorf("%s: %v", name, e)
		}
	}
	// An answer that is no object of the expected form is an error, too.
	c = start(&tb{TB: t}, (&fake{reply: func(m request) []string { return []string{answer(*m.ID, `"text"`)} }}).serve)
	if _, err := c.Execute("fake.a", nil); err == nil {
		t.Error("Execute with an answer that is no object: no error")
	}
}

// CallContext sends $/cancelRequest when its context ends and returns the answer of the
// plugin.
func TestCallContextCancels(t *testing.T) {
	c := start(&tb{TB: t}, (&fake{reply: func(m request) []string {
		if m.Method != "$/cancelRequest" {
			return []string{}
		}
		var p struct{ ID int }
		_ = json.Unmarshal(m.Params, &p)
		return []string{fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"error":{"code":-32800,"message":"cancelled"}}`, p.ID)}
	}}).serve)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.ExecuteContext(ctx, "fake.a", nil, Context{})
	if e, ok := errors.AsType[*Error](err); !ok || e.Code != -32800 {
		t.Errorf("error = %v, want -32800", err)
	}
}

// Start fails the test when initialize fails, and the cleanup reports a plugin that does
// not end or ends with an error.
func TestStartAndCleanupReports(t *testing.T) {
	for name, init := range map[string]string{"answer": `"text"`, "error": ""} {
		t.Run("initialize "+name, func(t *testing.T) {
			r := &tb{TB: t}
			f := &fake{initialize: init, reply: func(request) []string { return []string{} }}
			serve := f.serve
			if init == "" { // ends at once: initialize is not answered
				serve = func(context.Context, io.Reader, io.Writer, io.Writer) error { return nil }
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				start(r, serve)
			}()
			<-done
			if !r.reported("initialize: ") {
				t.Errorf("%s", r)
			}
		})
	}
	shortTimeout(t)
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) }) // runs after the cleanup of the subtest
	r := &tb{}
	t.Run("plugin hangs", func(t *testing.T) {
		r.TB = t
		start(r, (&fake{hold: hold, reply: func(request) []string { return []string{} }}).serve)
	})
	if !r.reported("plugin did not end within 200ms after stdin was closed") {
		t.Errorf("hangs: %s", r)
	}
	r = &tb{}
	t.Run("plugin fails", func(t *testing.T) {
		r.TB = t
		c := start(r, (&fake{stop: errors.New("broken pipe"), reply: func(request) []string { return nil }}).serve)
		_, _ = c.Execute("fake.a", nil)
	})
	if !r.reported("plugin ended with error: broken pipe") {
		t.Errorf("fails: %s", r)
	}
}

func TestLog(t *testing.T) {
	c := start(&tb{TB: t}, (&fake{reply: func(request) []string { return []string{} }}).serve)
	if !c.LogContains("started") || c.LogContains("never written") {
		t.Errorf("log = %q", c.Log())
	}
}

// CheckReference reports what Runnel could not show; AddAction refuses most of it already,
// so the checks are called directly.
func TestCheckReferenceMistakes(t *testing.T) {
	schema := map[string]any{"properties": map[string]any{"fields": map[string]any{"type": "array"}}}
	for _, tc := range []struct {
		kind string
		ref  runnel.Reference
		want string
	}{
		{"action", runnel.Reference{Errors: "Fails.", Records: "All."}, "action fake.x: Records is for transforms only"},
		{"action", runnel.Reference{Errors: "Fails.", Outputs: []runnel.OutputField{{Name: "output", Type: "text", Description: "x"}}},
			`action fake.x: output "output": type "text" is not one of`},
		{"transform", runnel.Reference{Errors: "Fails.", Records: "All.", Outputs: []runnel.OutputField{{Name: "<fields[].name>", Type: "any", Description: "x"}}},
			`transform fake.x: output "<fields[].name>": "fields[].name" is no field of the configuration`},
	} {
		r := &tb{TB: t}
		checkReference(r, tc.kind, "fake.x", tc.ref, schema)
		if !r.reported(tc.want) {
			t.Errorf("%s; want %q", r, tc.want)
		}
	}
}
