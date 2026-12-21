package configresolve

import (
	"flag"
	"strings"
	"testing"

	"github.com/posthog/duckgres/configloader"
	"github.com/posthog/duckgres/server"
)

func TestParseByteSize(t *testing.T) {
	valid := map[string]int64{
		"1048576": 1 << 20,
		"512B":    512,
		"64KiB":   64 << 10,
		"64kb":    64 << 10,
		"32MiB":   32 << 20,
		"32 MB":   32 << 20,
		"2.5GiB":  5 << 29,
		"2G":      2 << 30,
	}
	for in, want := range valid {
		got, err := parseByteSize(in)
		if err != nil || got != want {
			t.Errorf("parseByteSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "MiB", "12XB", "-1", "1e400"} {
		if _, err := parseByteSize(in); err == nil {
			t.Errorf("parseByteSize(%q) succeeded", in)
		}
	}
}

func TestResolveEffectiveProtocolLimitsPrecedence(t *testing.T) {
	fileCfg := &configloader.FileConfig{ProtocolMemoryBudget: "192MiB", MaxWireMessageSize: "16MiB"}
	env := map[string]string{
		"DUCKGRES_PROTOCOL_MEMORY_BUDGET": "512MiB",
		"DUCKGRES_MAX_WIRE_MESSAGE_SIZE":  "8MiB",
	}
	getenv := func(k string) string { return env[k] }

	resolved := ResolveEffective(nil, CLIInputs{}, nil, nil)
	if resolved.Server.ProtocolMemoryBudget != 0 || resolved.Server.MaxWireMessageSize != 0 {
		t.Fatalf("defaults = %d/%d, want 0/0 (server defaults)", resolved.Server.ProtocolMemoryBudget, resolved.Server.MaxWireMessageSize)
	}

	resolved = ResolveEffective(fileCfg, CLIInputs{}, nil, nil)
	if resolved.Server.ProtocolMemoryBudget != 192<<20 || resolved.Server.MaxWireMessageSize != 16<<20 {
		t.Fatalf("yaml = %d/%d", resolved.Server.ProtocolMemoryBudget, resolved.Server.MaxWireMessageSize)
	}

	resolved = ResolveEffective(fileCfg, CLIInputs{}, getenv, nil)
	if resolved.Server.ProtocolMemoryBudget != 512<<20 || resolved.Server.MaxWireMessageSize != 8<<20 {
		t.Fatalf("env = %d/%d", resolved.Server.ProtocolMemoryBudget, resolved.Server.MaxWireMessageSize)
	}

	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	inputs := RegisterCLIInputsFlags(fs)
	if err := fs.Parse([]string{"--protocol-memory-budget=1GiB", "--max-wire-message-size=4MiB"}); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	resolved = ResolveEffective(fileCfg, inputs(), getenv, nil)
	if resolved.Server.ProtocolMemoryBudget != 1<<30 || resolved.Server.MaxWireMessageSize != 4<<20 {
		t.Fatalf("cli = %d/%d", resolved.Server.ProtocolMemoryBudget, resolved.Server.MaxWireMessageSize)
	}
}

func TestResolveEffectiveProtocolLimitsInvalidValuesWarn(t *testing.T) {
	var warnings []string
	warn := func(msg string) { warnings = append(warnings, msg) }
	fileCfg := &configloader.FileConfig{ProtocolMemoryBudget: "lots", MaxWireMessageSize: "16XB"}
	resolved := ResolveEffective(fileCfg, CLIInputs{}, nil, warn)
	if resolved.Server.ProtocolMemoryBudget != 0 || resolved.Server.MaxWireMessageSize != 0 {
		t.Fatalf("invalid values applied: %d/%d", resolved.Server.ProtocolMemoryBudget, resolved.Server.MaxWireMessageSize)
	}
	joined := strings.Join(warnings, "\n")
	if !strings.Contains(joined, "protocol_memory_budget") || !strings.Contains(joined, "max_wire_message_size") {
		t.Fatalf("warnings = %q", warnings)
	}
}

func TestValidateProtocolLimits(t *testing.T) {
	cases := []struct {
		name                string
		budget, message     int64
		wantBudget, wantMsg int64
		wantWarning         bool
	}{
		{"defaults", 0, 0, 0, 0, false},
		{"consistent", 512 << 20, 64 << 20, 512 << 20, 64 << 20, false},
		{"negative", -1, -1, 0, 0, true},
		{"budget below minimum", 1 << 20, 0, server.MinProtocolMemoryBudget, server.MinProtocolMemoryBudget / 2, true},
		{"message below minimum", 0, 1024, 0, minMaxWireMessageSize, true},
		{"message above protocol ceiling", 8 << 30, 2 << 30, 8 << 30, 1 << 30, true},
		{"message above half the budget", 0, 100 << 20, 0, server.DefaultProtocolMemoryBudget / 2, true},
		{"default message above half a small budget", 16 << 20, 0, 16 << 20, 8 << 20, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			warned := false
			budget, msg := validateProtocolLimits(tc.budget, tc.message, func(string) { warned = true })
			if budget != tc.wantBudget || msg != tc.wantMsg || warned != tc.wantWarning {
				t.Fatalf("got %d/%d warned=%v, want %d/%d warned=%v", budget, msg, warned, tc.wantBudget, tc.wantMsg, tc.wantWarning)
			}
		})
	}
}
