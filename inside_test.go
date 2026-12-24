package runnel_test

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"

	runnel "github.com/runnelhq/sdk-go"
	"github.com/runnelhq/sdk-go/runneltest"
)

type ratioConfig struct {
	Value float64 `json:"value" doc:"Number to divide by"`
}

// newReach has an action and a transform inside the run and one of each acting outside.
func newReach() *runnel.Plugin {
	p := runnel.New("calc", "1.0.0")
	runnel.AddAction(p, runnel.Action[ratioConfig]{
		Type: "calc.ratio", Label: "Ratio", Description: "Divides one by the value", Inside: true,
		Run: func(_ context.Context, _ *runnel.Call, c ratioConfig) (any, error) {
			return map[string]any{"ratio": 1 / c.Value}, nil
		},
	})
	runnel.AddAction(p, runnel.Action[struct{}]{
		Type: "calc.fetch", Label: "Fetch", Description: "Reads a rate from a server",
		Run: func(context.Context, *runnel.Call, struct{}) (any, error) { return 1, nil },
	})
	runnel.AddTransform(p, runnel.Transform[ratioConfig]{
		Type: "calc.ratios", Label: "Ratios", Description: "Divides each number by the value", Inside: true,
		Run: func(ctx context.Context, s *runnel.Stream, c ratioConfig) error {
			out := runnel.Fields{{Name: "ratio", Type: runnel.TypeFloat}, {Name: "parts", Type: runnel.TypeJSON}}
			for {
				b, ok, err := s.Next(ctx)
				if err != nil || !ok {
					return err
				}
				rows := make([][]any, len(b.Rows))
				for i, row := range b.Rows {
					n, _ := row[0].(float64)
					rows[i] = []any{n / c.Value, map[string]any{"half": n / 2}}
					if c.Value == 1 && n == 0 { // an infinite number in a nested value
						rows[i] = []any{n, map[string]any{"half": math.Inf(1)}}
					}
				}
				if err := s.Emit(ctx, runnel.ToMain, out, rows); err != nil {
					return err
				}
			}
		},
	})
	runnel.AddTransform(p, runnel.Transform[struct{}]{
		Type: "calc.load", Label: "Load", Description: "Reads numbers from a file", Category: runnel.CategoryInput,
		Run: func(context.Context, *runnel.Stream, struct{}) error { return nil },
	})
	return p
}

func TestInsideInDescribe(t *testing.T) {
	c := runneltest.Start(t, newReach())
	raw, err := c.Call("describe", struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	var d struct {
		Actions    []map[string]any `json:"actions"`
		Transforms []map[string]any `json:"transforms"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	// Inside types say "external": false; all others leave it out, which Runnel reads as
	// acting outside (ADR 0033).
	for _, typ := range append(d.Actions, d.Transforms...) {
		external, has := typ["external"]
		switch typ["type"] {
		case "calc.ratio", "calc.ratios":
			if external != false {
				t.Errorf("%s: external = %v, want false", typ["type"], external)
			}
		default:
			if has {
				t.Errorf("%s: external = %v, want none", typ["type"], external)
			}
		}
	}
}

func TestEmitNotFinite(t *testing.T) {
	c := runneltest.Start(t, newReach())
	batch := runnel.Batch{Fields: runnel.Fields{{Name: "n", Type: runnel.TypeFloat}}, Rows: [][]any{{4.0}, {0.0}}}
	for _, tc := range []struct {
		value float64
		want  string
	}{
		{0, `record 1 for "main", field "ratio": the value is NaN or infinite`}, // 4/0
		{1, `record 2 for "main", field "parts": the value is NaN or infinite`},
	} {
		res, err := c.RunTransform("calc.ratios", map[string]any{"value": tc.value}, batch)
		if err != nil || !strings.Contains(res.Error, tc.want) {
			t.Errorf("value %v: error = %q, %v, want %q", tc.value, res.Error, err, tc.want)
		}
	}
	res, err := c.RunTransform("calc.ratios", map[string]any{"value": 2}, batch)
	if err != nil || res.Error != "" || len(res.Records(runnel.ToMain)) != 2 {
		t.Errorf("finite numbers: %v, %v", res, err)
	}
}

func TestResultNotFinite(t *testing.T) {
	c := runneltest.Start(t, newReach())
	_, err := c.Execute("calc.ratio", map[string]any{"value": 0})
	if err == nil || !strings.Contains(err.Error(), "the plugin cannot encode its result: a number is NaN or infinite") {
		t.Errorf("error = %v", err)
	}
	out, err := c.Execute("calc.ratio", map[string]any{"value": 4})
	if err != nil || string(out) != `{"ratio":0.25}` {
		t.Errorf("output = %s, %v", out, err)
	}
}
