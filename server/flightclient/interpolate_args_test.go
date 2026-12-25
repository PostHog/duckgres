package flightclient

import (
	"context"
	"errors"
	"math"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/posthog/duckgres/server/sqlcore"
)

func interpolateArgs(query string, args []any) (string, error) {
	return sqlcore.SubstituteArgs(query, args)
}

func TestFlightExecutorPropagatesRenderAdmissionError(t *testing.T) {
	// A render refusal occurs before either method needs a Flight client.
	exec := NewFlightExecutorFromClient(nil, "test-session")
	t.Cleanup(func() { _ = exec.Close() })
	denied := errors.New("render budget exhausted")
	ctx := sqlcore.WithParamRenderBudget(context.Background(), func(int64) error { return denied }, func(int64) {
		t.Error("released a refused reservation")
	})
	if _, err := exec.QueryContext(ctx, "SELECT $1, $1", "1.25"); err != denied {
		t.Fatalf("QueryContext error = %v, want %v", err, denied)
	}
	if _, err := exec.ExecContext(ctx, "INSERT INTO t VALUES ($1), ($1)", "1.25"); err != denied {
		t.Fatalf("ExecContext error = %v, want %v", err, denied)
	}
}

func TestInterpolateArgs(t *testing.T) {
	tests := []struct {
		name  string
		query string
		args  []any
		want  string
	}{
		{
			name:  "single $1",
			query: "SELECT table_name FROM information_schema.tables WHERE table_schema = $1",
			args:  []any{"fivetran_testing_schema_abc"},
			want:  "SELECT table_name FROM information_schema.tables WHERE table_schema = 'fivetran_testing_schema_abc'",
		},
		{
			name:  "multiple $n in order",
			query: "SELECT * FROM t WHERE a = $1 AND b = $2 AND c = $3",
			args:  []any{1, "two", true},
			want:  "SELECT * FROM t WHERE a = 1 AND b = 'two' AND c = TRUE",
		},
		{
			name:  "$N positional",
			query: "SELECT * FROM t WHERE a = $1 AND b = $2",
			args:  []any{int64(7), "x"},
			want:  "SELECT * FROM t WHERE a = 7 AND b = 'x'",
		},
		{
			name:  "$N multi-digit and reuse",
			query: "SELECT $10, $1",
			args:  []any{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"},
			want:  "SELECT 'j', 'a'",
		},
		{
			name:  "unused trailing args are allowed",
			query: "SELECT $1",
			args:  []any{1, 2},
			want:  "SELECT 1",
		},
		{
			name:  "$1 inside single-quoted literal is not replaced",
			query: "SELECT 'is this $1 or ?' WHERE x = $1",
			args:  []any{5},
			want:  "SELECT 'is this $1 or ?' WHERE x = 5",
		},
		{
			name:  "$1 inside double-quoted identifier is not replaced",
			query: `SELECT "weird$1?col" FROM t WHERE x = $1`,
			args:  []any{5},
			want:  `SELECT "weird$1?col" FROM t WHERE x = 5`,
		},
		{
			name:  "$1 inside line comment is not replaced",
			query: "SELECT 1 -- a $1 ? here\nWHERE x = $1",
			args:  []any{9},
			want:  "SELECT 1 -- a $1 ? here\nWHERE x = 9",
		},
		{
			name:  "line comment ends at CR",
			query: "SELECT 1 -- a $2 here\rWHERE x = $1",
			args:  []any{9},
			want:  "SELECT 1 -- a $2 here\rWHERE x = 9",
		},
		{
			name:  "$1 inside block comment is not replaced",
			query: "SELECT 1 /* $1 ? ignored */ WHERE x = $1",
			args:  []any{9},
			want:  "SELECT 1 /* $1 ? ignored */ WHERE x = 9",
		},
		{
			name:  "nested block comment",
			query: "SELECT 1 /* outer /* inner */ $2 ? still a comment */ WHERE x = $1",
			args:  []any{9},
			want:  "SELECT 1 /* outer /* inner */ $2 ? still a comment */ WHERE x = 9",
		},
		{
			name:  "backslash-escaped quote in E-string",
			query: `SELECT E'it\'s $2 ?' WHERE x = $1`,
			args:  []any{9},
			want:  `SELECT E'it\'s $2 ?' WHERE x = 9`,
		},
		{
			name:  "dollar-quoted strings",
			query: "SELECT $$ $2 ? $$, $tag$ $3 $tag$ WHERE x = $1",
			args:  []any{9},
			want:  "SELECT $$ $2 ? $$, $tag$ $3 $tag$ WHERE x = 9",
		},
		{
			name:  "identifier containing $ is not a parameter",
			query: "SELECT t$1 FROM x WHERE y = $1",
			args:  []any{9},
			want:  "SELECT t$1 FROM x WHERE y = 9",
		},
		{
			name:  "string arg with single quote is escaped",
			query: "WHERE s = $1",
			args:  []any{"o'brien"},
			want:  "WHERE s = 'o''brien'",
		},
		{
			name:  "string arg that looks like SQL stays one literal",
			query: "WHERE s = $1",
			args:  []any{"x' OR '1'='1"},
			want:  "WHERE s = 'x'' OR ''1''=''1'",
		},
		{
			name:  "doubled-quote escape inside literal preserved",
			query: "SELECT 'a''$1b' WHERE x = $1",
			args:  []any{1},
			want:  "SELECT 'a''$1b' WHERE x = 1",
		},
		{
			name:  "nil arg becomes NULL",
			query: "WHERE a = $1",
			args:  []any{nil},
			want:  "WHERE a = NULL",
		},
		{
			name:  "negative number is parenthesized",
			query: "SELECT 5-$1",
			args:  []any{-3},
			want:  "SELECT 5-(-3)",
		},
		{
			name:  "negative float is parenthesized",
			query: "SELECT 5-$1",
			args:  []any{-1.5},
			want:  "SELECT 5-(-1.5)",
		},
		{
			name:  "MinInt64",
			query: "SELECT 0-$1",
			args:  []any{int64(math.MinInt64)},
			want:  "SELECT 0-(-9223372036854775808)",
		},
		{
			name:  "negative zero",
			query: "SELECT 1-$1",
			args:  []any{math.Copysign(0, -1)},
			want:  "SELECT 1-(-0)",
		},
		{
			name:  "NaN and infinities",
			query: "SELECT $1, $2, $3",
			args:  []any{math.NaN(), math.Inf(1), float32(math.Inf(-1))},
			want:  "SELECT ('NaN'::DOUBLE), ('Infinity'::DOUBLE), ('-Infinity'::DOUBLE)",
		},
		{
			name:  "big.Int values",
			query: "SELECT $1, 1-$2, $3",
			args:  []any{big.NewInt(12), big.NewInt(-12), (*big.Int)(nil)},
			want:  "SELECT 12, 1-(-12), NULL",
		},
		{
			name:  "blob one escape per byte",
			query: "SELECT $1, $2",
			args:  []any{[]byte{0x41, 0x00, 0xff}, []byte{}},
			want:  `SELECT ('\x41\x00\xff'::BLOB), (''::BLOB)`,
		},
		{
			name:  "unsigned and small ints",
			query: "SELECT $1, $2, $3, $4",
			args:  []any{uint8(255), uint64(math.MaxUint64), int8(-8), int16(16)},
			want:  "SELECT 255, 18446744073709551615, (-8), 16",
		},
		{
			name:  "time.Time",
			query: "SELECT $1",
			args:  []any{time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC)},
			want:  "SELECT '2024-01-02 03:04:05.123456'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := interpolateArgs(tt.query, tt.args)
			if err != nil {
				t.Fatalf("interpolateArgs(%q, %v): %v", tt.query, tt.args, err)
			}
			if got != tt.want {
				t.Fatalf("interpolateArgs(%q, %v)\n  = %q\n want %q", tt.query, tt.args, got, tt.want)
			}
		})
	}
}

// ArgLiteralSizeBound must never be below the rendered literal, for every
// value type formatArgValue accepts, so COPY fallback batch sizing never
// undercounts what is sent.
func TestArgLiteralSizeBoundCoversRenderedLiteral(t *testing.T) {
	hugeNeg, _ := new(big.Int).SetString("-"+strings.Repeat("9", 400), 10)
	hugePos, _ := new(big.Int).SetString(strings.Repeat("9", 400), 10)
	values := []any{
		nil,
		"",
		"plain",
		strings.Repeat("'", 1000),
		"it's",
		"$1 -- /* '' */",
		[]byte(nil),
		[]byte{},
		[]byte{0},
		[]byte(strings.Repeat("\xff", 300)),
		true,
		false,
		0,
		math.MinInt64,
		math.MaxInt64,
		int8(math.MinInt8),
		int8(math.MaxInt8),
		int16(math.MinInt16),
		int16(math.MaxInt16),
		int32(math.MinInt32),
		int32(math.MaxInt32),
		int64(math.MinInt64),
		int64(math.MaxInt64),
		uint(0),
		uint(math.MaxUint),
		uint8(math.MaxUint8),
		uint16(math.MaxUint16),
		uint32(math.MaxUint32),
		uint64(math.MaxUint64),
		float32(0),
		float32(-math.MaxFloat32),
		float32(-math.SmallestNonzeroFloat32),
		float32(math.Inf(-1)),
		float32(math.NaN()),
		0.0,
		math.Copysign(0, -1),
		-math.MaxFloat64,
		-math.SmallestNonzeroFloat64,
		-2.2250738585072014e-308,
		-1.2345678901234567e-123,
		math.Inf(1),
		math.Inf(-1),
		math.NaN(),
		time.Time{},
		time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC),
		time.Date(-292277022399, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(292277026596, 12, 31, 23, 59, 59, 999999000, time.UTC),
		time.Unix(math.MinInt64, 0).UTC(),
		time.Unix(math.MaxInt64, 999999999).UTC(),
		big.NewInt(0),
		big.NewInt(-1),
		hugeNeg,
		hugePos,
		(*big.Int)(nil),
	}
	for _, v := range values {
		rendered, err := formatArgValue(v)
		if err != nil {
			t.Fatalf("formatArgValue(%T %v): %v", v, v, err)
		}
		if bound := ArgLiteralSizeBound(v); bound < int64(len(rendered)) {
			t.Errorf("ArgLiteralSizeBound(%T) = %d, below rendered length %d (%.40q)", v, bound, len(rendered), rendered)
		}
	}

	// Types the formatter refuses are never inlined.
	for _, v := range []any{struct{ A string }{A: "x'y"}, new(int), []string{"a"}} {
		if _, err := formatArgValue(v); err == nil {
			t.Errorf("formatArgValue(%T) succeeded, want an error for an unsupported type", v)
		}
	}
}

func TestInterpolateArgsRejects(t *testing.T) {
	type unsupported struct{ v int }
	tests := []struct {
		name  string
		query string
		args  []any
		code  string
	}{
		{"bare question mark", "WHERE a = ?", []any{1}, "42601"},
		{"numbered question mark", "WHERE a = ?1", []any{1}, "42601"},
		{"mixed question mark and $n", "WHERE a = $1 AND b = ?", []any{1, 2}, "42601"},
		{"named parameter", "WHERE a = $name", []any{1}, "42601"},
		{"$0", "WHERE a = $0", []any{1}, "42P02"},
		{"leading zero", "WHERE a = $01", []any{1}, "42601"},
		{"underscore in number", "WHERE a = $1_0", []any{1}, "42601"},
		{"out of range", "WHERE a = $2", []any{1}, "42P02"},
		{"huge number", "WHERE a = $99999999999", []any{1}, "42P02"},
		{"unterminated string", "WHERE a = $1 AND b = 'x", []any{1}, "42601"},
		{"unterminated block comment", "WHERE a = $1 /* /* */", []any{1}, "42601"},
		{"unterminated dollar quote", "WHERE a = $1 AND b = $$x", []any{1}, "42601"},
		{"unicode escape string", "WHERE a = $1 AND b = U&'x'", []any{1}, "0A000"},
		{"unicode escape identifier", `WHERE a = $1 AND U&"b" = 1`, []any{1}, "0A000"},
		{"NUL in template", "WHERE a = $1\x00", []any{1}, "22021"},
		{"invalid UTF-8 in template", "WHERE a = $1 AND b = '\xff'", []any{1}, "22021"},
		{"NUL in string arg", "WHERE a = $1", []any{"value\x00tail"}, "22021"},
		{"invalid UTF-8 in string arg", "WHERE a = $1", []any{"value\xfftail"}, "22021"},
		{"unsupported arg type", "WHERE a = $1", []any{unsupported{1}}, "XX000"},
		{"unsupported pointer type", "WHERE a = $1", []any{new(int)}, "XX000"},
		{"literal merges with following number", "SELECT 1$1", []any{2}, "XX000"},
		{"literal merges with following identifier", "SELECT $1abc", []any{true}, "XX000"},
		{"literal joins a following string", "SELECT $1\n'b'", []any{"first-value"}, "XX000"},
		{"literal joins a preceding string", "SELECT 'a'\n$1", []any{"second-value"}, "XX000"},
		{"literal gains an exponent", "SELECT $1e5", []any{5}, "XX000"},
		{"literal number gains a fraction", "SELECT $1.5", []any{1}, "XX000"},
		{"literal number after a dot", "SELECT x.$1", []any{5}, "XX000"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := interpolateArgs(tt.query, tt.args)
			if err == nil {
				t.Fatalf("interpolateArgs(%q) = %q, want an error", tt.query, got)
			}
			pe, ok := err.(*sqlcore.ParamError)
			if !ok {
				t.Fatalf("error %T %v, want *sqlcore.ParamError", err, err)
			}
			if pe.Code != tt.code {
				t.Fatalf("SQLSTATE %s (%s), want %s", pe.Code, pe.Msg, tt.code)
			}
			for _, a := range tt.args {
				if s, ok := a.(string); ok && strings.Contains(pe.Msg, s) {
					t.Fatalf("error message %q echoes the argument value", pe.Msg)
				}
			}
		})
	}
}

func TestFormatArgValue(t *testing.T) {
	for _, tc := range []struct {
		in   any
		want string
	}{
		{nil, "NULL"},
		{"o'b", "'o''b'"},
		{true, "TRUE"},
		{false, "FALSE"},
		{-3, "(-3)"},
		{int64(math.MinInt64), "(-9223372036854775808)"},
		{float32(0.1), "0.1"},
		{1e21, "1e+21"},
		{-1e-7, "(-1e-07)"},
		{math.NaN(), "('NaN'::DOUBLE)"},
		{[]byte(nil), "NULL"},
		{[]byte("AB"), `('\x41\x42'::BLOB)`},
		{(*big.Int)(nil), "NULL"},
	} {
		got, err := formatArgValue(tc.in)
		if err != nil {
			t.Fatalf("formatArgValue(%#v): %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("formatArgValue(%#v) = %q, want %q", tc.in, got, tc.want)
		}
	}
	if _, err := formatArgValue(struct{}{}); err == nil {
		t.Fatal("formatArgValue(struct{}{}) succeeded, want an error for an unsupported type")
	}
}
