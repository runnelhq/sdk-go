package runnel

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestConfigSchemaFor(t *testing.T) {
	type inner struct {
		Port uint `json:"port" schema:"default=389"`
	}
	type config struct {
		Embedded
		Mode    string            `json:"mode" doc:"Mode" schema:"enum=a|b,default=a"`
		Only    string            `json:"only" schema:"only=mode:b,group=Advanced"`
		Fields  []string          `json:"fields" schema:"format=runnel-field"`
		Env     map[string]string `json:"env" schema:"format=runnel-secret"`
		Wait    string            `json:"wait" schema:"format=runnel-duration,example=30s"`
		Ratio   float64           `json:"ratio" schema:"example=0.5"`
		Inner   *inner            `json:"inner"`
		Any     any               `json:"any"`
		Skipped string            `json:"skipped" schema:"-"`
		Hidden  string            `json:"-"`
		private string
	}
	s, err := ConfigSchemaFor(config{})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(s)
	want := `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{` +
		`"base":{"type":"string"},` +
		`"mode":{"type":"string","description":"Mode","enum":["a","b"],"default":"a"},` +
		`"only":{"type":"string","x-runnel-only":{"mode":["b"]},"x-runnel-group":"Advanced"},` +
		`"fields":{"type":"array","items":{"type":"string","format":"runnel-field"}},` +
		`"env":{"type":"object","format":"runnel-secret","additionalProperties":{"type":"string","format":"runnel-secret"}},` +
		`"wait":{"type":"string","format":"runnel-duration","examples":["30s"]},` +
		`"ratio":{"type":"number","examples":[0.5]},` +
		`"inner":{"type":"object","properties":{"port":{"type":"integer","default":389,"minimum":0}},"additionalProperties":false},` +
		`"any":{}},"additionalProperties":false}`
	if string(got) != want {
		t.Errorf("schema\n got %s\nwant %s", got, want)
	}
	_ = config{}.private
}

type Embedded struct {
	Base string `json:"base"`
}

func TestSchemaForErrors(t *testing.T) {
	tests := map[string]any{
		"not a struct": 5,
		"unknown option": struct {
			X string `json:"x" schema:"size=3"`
		}{},
		"bad default": struct {
			X int `json:"x" schema:"default=abc"`
		}{},
		"format on int": struct {
			X int `json:"x" schema:"format=runnel-text"`
		}{},
		"only no sibling": struct {
			X string `json:"x" schema:"only=y:a"`
		}{},
		"twice": struct {
			Embedded
			B string `json:"base"`
		}{},
		"map key": struct {
			X map[int]string `json:"x"`
		}{},
		"chan": struct {
			X chan int `json:"x"`
		}{},
		"only syntax": struct {
			X string `json:"x" schema:"only=y"`
		}{},
		"connection with format": struct {
			X string `json:"x" schema:"connection=sql,format=runnel-text"`
		}{},
		"bad example": struct {
			X int `json:"x" schema:"example=many"`
		}{},
		"recursive": node{},
		"list of chan": struct {
			X []chan int `json:"x"`
		}{},
		"map of chan": struct {
			X map[string]chan int `json:"x"`
		}{},
	}
	for name, config := range tests {
		if _, err := ConfigSchemaFor(config); err == nil {
			t.Errorf("%s: no error", name)
		} else if strings.Contains(err.Error(), "reflect") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

type node struct {
	Next *node `json:"next"`
}

// Pointers are described like the values they point to, also embedded ones.
func TestSchemaPointers(t *testing.T) {
	s, err := ConfigSchemaFor(&struct {
		*Embedded
		P *int `json:"p"`
	}{})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(s.Properties)
	if want := `{"base":{"type":"string"},"p":{"type":"integer"}}`; string(got) != want {
		t.Errorf("properties = %s, want %s", got, want)
	}
}

// Defaults, examples and enums take the type of their field.
func TestSchemaValueTypes(t *testing.T) {
	type config struct {
		On    bool    `json:"on" schema:"default=true"`
		Ratio float64 `json:"ratio" schema:"default=1.5,enum=1.5|2.5"`
		Count int     `json:"count" schema:"example=3"`
	}
	s, err := ConfigSchemaFor(config{})
	if err != nil {
		t.Fatal(err)
	}
	on, _ := s.Properties.Lookup("on")
	ratio, _ := s.Properties.Lookup("ratio")
	count, _ := s.Properties.Lookup("count")
	if on.Default != true || ratio.Default != 1.5 || ratio.Enum[1] != 2.5 || count.Examples[0] != int64(3) {
		t.Errorf("on %v, ratio %v %v, count %v", on.Default, ratio.Default, ratio.Enum, count.Examples)
	}
	for name, c := range map[string]any{
		"bool": struct {
			X bool `json:"x" schema:"default=maybe"`
		}{},
		"number": struct {
			X float64 `json:"x" schema:"enum=a|b"`
		}{},
		"list": struct {
			X []int `json:"x" schema:"default=1"`
		}{},
	} {
		if _, err := ConfigSchemaFor(c); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
