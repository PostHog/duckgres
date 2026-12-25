package sqlcore

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestLiteralGrammar(t *testing.T) {
	valid := []Literal{
		{LitNull, "NULL"},
		{LitBool, "TRUE"},
		{LitBool, "FALSE"},
		{LitString, "''"},
		{LitString, "'it''s'"},
		{LitString, "'line\nbreak -- /* $1 ?'"},
		{LitNumber, "0"},
		{LitNumber, "1.5"},
		{LitNumber, "1e+21"},
		{LitNumber, "1.5e-07"},
		{LitSignedNumber, "(-3)"},
		{LitSignedNumber, "(-1.5e-07)"},
		{LitBlob, "(''::BLOB)"},
		{LitBlob, `('\x00\xff'::BLOB)`},
		{LitDouble, "('NaN'::DOUBLE)"},
		{LitDouble, "('Infinity'::DOUBLE)"},
		{LitDouble, "('-Infinity'::DOUBLE)"},
	}
	for _, lit := range valid {
		if _, ok := literalTokens(lit); !ok {
			t.Errorf("literal %+v rejected", lit)
		}
	}
	invalid := []Literal{
		{LitNull, "null"},
		{LitBool, "1"},
		{LitString, "'a'b'"},
		{LitString, "'a"},
		{LitString, "'a\x00'"},
		{LitNumber, "-3"},
		{LitNumber, "1e5"},
		{LitNumber, "1--"},
		{LitNumber, ".5"},
		{LitSignedNumber, "-3"},
		{LitSignedNumber, "(--3)"},
		{LitBlob, `('\x4142'::BLOB)`},
		{LitBlob, `('\xFF'::BLOB)`},
		{LitBlob, "('x'::BLOB)"},
		{LitBlob, `'\x00'::BLOB`},
		{LitBlob, `('\x00'::BLOB`},
		{LitBlob, `'\x00'::BLOB)`},
		{LitBlob, "('::BLOB)"},
		{LitDouble, "('nan'::DOUBLE)"},
		{LitDouble, "('1'::DOUBLE)"},
		{LitDouble, "'NaN'::DOUBLE"},
		{LiteralKind(99), "1"},
	}
	for _, lit := range invalid {
		if _, ok := literalTokens(lit); ok {
			t.Errorf("literal %+v accepted", lit)
		}
	}
}

func TestLongLiteralUsesTokenSizedScratch(t *testing.T) {
	lit := Literal{LitString, "'" + strings.Repeat("0", 512) + "'"}
	tokens, ok := literalTokens(lit)
	if !ok || len(tokens) != 1 {
		t.Fatalf("literalTokens returned %d tokens, valid = %v", len(tokens), ok)
	}
	if cap(tokens) > 2 {
		t.Fatalf("literal token capacity = %d, want at most 2", cap(tokens))
	}
}

func TestFormatArgLiteralKinds(t *testing.T) {
	for _, tc := range []struct {
		in   any
		kind LiteralKind
		text string
	}{
		{nil, LitNull, "NULL"},
		{"x", LitString, "'x'"},
		{true, LitBool, "TRUE"},
		{-1, LitSignedNumber, "(-1)"},
		{int64(math.MinInt64), LitSignedNumber, "(-9223372036854775808)"},
		{uint(1), LitNumber, "1"},
		{math.Copysign(0, -1), LitSignedNumber, "(-0)"},
		{math.Inf(-1), LitDouble, "('-Infinity'::DOUBLE)"},
		{float32(math.NaN()), LitDouble, "('NaN'::DOUBLE)"},
		{[]byte{0xab}, LitBlob, `('\xab'::BLOB)`},
		{[]byte{}, LitBlob, "(''::BLOB)"},
	} {
		lit, err := FormatArgLiteral(tc.in)
		if err != nil {
			t.Fatalf("FormatArgLiteral(%#v): %v", tc.in, err)
		}
		if lit.Kind != tc.kind || lit.Text != tc.text {
			t.Errorf("FormatArgLiteral(%#v) = %+v, want {%d %q}", tc.in, lit, tc.kind, tc.text)
		}
		if _, ok := literalTokens(lit); !ok {
			t.Errorf("FormatArgLiteral(%#v) = %+v fails its own grammar", tc.in, lit)
		}
	}
}

// A token after a placeholder applies to the substituted value, as it does
// to a bound parameter: a typed literal is parenthesized, so the token can
// never extend its type name ('...'::BLOB[1] is a cast to an array type and
// 'NaN'::DOUBLE precision a cast to DOUBLE PRECISION).
func TestSubstituteArgsPostfixTokensStayOutsideTypedLiterals(t *testing.T) {
	for _, tc := range []struct {
		template string
		arg      any
		want     string
	}{
		{"SELECT $1[1]", []byte("AB"), `SELECT ('\x41\x42'::BLOB)[1]`},
		{"SELECT $1[1:1]", []byte{}, `SELECT (''::BLOB)[1:1]`},
		{"SELECT $1 precision", math.NaN(), "SELECT ('NaN'::DOUBLE) precision"},
		{"SELECT $1 precision", math.Inf(-1), "SELECT ('-Infinity'::DOUBLE) precision"},
		{"SELECT $1[1]", -3, "SELECT (-3)[1]"},
		{"SELECT $1::INT[]", math.Inf(1), "SELECT ('Infinity'::DOUBLE)::INT[]"},
		{"SELECT $1.x", []byte{0}, `SELECT ('\x00'::BLOB).x`},
	} {
		got, err := SubstituteArgs(tc.template, []any{tc.arg})
		if err != nil {
			t.Fatalf("SubstituteArgs(%q, %#v): %v", tc.template, tc.arg, err)
		}
		if got != tc.want {
			t.Errorf("SubstituteArgs(%q, %#v) = %q, want %q", tc.template, tc.arg, got, tc.want)
		}
	}
}

// A literal that does not match its declared grammar never reaches the
// output, and the refusal is counted.
func TestSubstituteLiteralsRefusesMalformedLiteral(t *testing.T) {
	before := testutil.ToFloat64(paramSubstitutionFailures.WithLabelValues(substFailureShape))
	_, err := SubstituteLiterals("SELECT $1", []Literal{{LitNumber, "1 -- x"}})
	pe, ok := err.(*ParamError)
	if !ok || pe.Code != "XX000" {
		t.Fatalf("err = %v, want an XX000 ParamError", err)
	}
	if strings.Contains(pe.Msg, "SELECT") || strings.Contains(pe.Msg, "1 -- x") {
		t.Fatalf("error message %q includes statement or value text", pe.Msg)
	}
	if got := testutil.ToFloat64(paramSubstitutionFailures.WithLabelValues(substFailureShape)); got != before+1 {
		t.Fatalf("shape failure counter = %v, want %v", got, before+1)
	}
}

func TestSubstituteArgsCountsRefusals(t *testing.T) {
	tmpl := testutil.ToFloat64(paramSubstitutionFailures.WithLabelValues(substFailureTemplate))
	arg := testutil.ToFloat64(paramSubstitutionFailures.WithLabelValues(substFailureArgument))
	if _, err := SubstituteArgs("SELECT ?", []any{1}); err == nil {
		t.Fatal("bare ? accepted")
	}
	if _, err := SubstituteArgs("SELECT $1", []any{struct{}{}}); err == nil {
		t.Fatal("unsupported argument type accepted")
	}
	if got := testutil.ToFloat64(paramSubstitutionFailures.WithLabelValues(substFailureTemplate)); got != tmpl+1 {
		t.Fatalf("template refusals = %v, want %v", got, tmpl+1)
	}
	if got := testutil.ToFloat64(paramSubstitutionFailures.WithLabelValues(substFailureArgument)); got != arg+1 {
		t.Fatalf("argument refusals = %v, want %v", got, arg+1)
	}
}

func TestSubstituteArgsNoArgs(t *testing.T) {
	if got, err := SubstituteArgs("SELECT '$1', 1", nil); err != nil || got != "SELECT '$1', 1" {
		t.Fatalf("no-arg template without parameters = %q, %v", got, err)
	}
	if _, err := SubstituteArgs("SELECT $1", nil); err == nil {
		t.Fatal("$1 with no arguments accepted")
	}
}

func TestSubstituteArgsRenderBudget(t *testing.T) {
	const limit = 2500
	denied := errors.New("test budget exhausted")
	var used int64
	ctx := WithParamRenderBudget(context.Background(), func(n int64) error {
		if used+n > limit {
			return denied
		}
		used += n
		return nil
	}, func(n int64) { used -= n })
	arg := strings.Repeat("9", 512)
	args := []any{arg}
	const single = "SELECT '$1', $1"
	got, release, err := SubstituteArgsContext(ctx, single, args)
	if err != nil {
		t.Fatal(err)
	}
	if want := "SELECT '$1', '" + arg + "'"; got != want {
		t.Fatal("assembled SQL differs from the statement with one replacement")
	}
	if used != 2*int64(len(got)) {
		t.Errorf("used = %d after substitution, want %d bytes for SQL and its encoded request", used, 2*len(got))
	}
	release()
	if used != 0 {
		t.Fatalf("used = %d after releasing SQL", used)
	}

	got, _, err = SubstituteArgsContext(ctx, "SELECT $1, $1, $1", args)
	if err != denied || got != "" {
		t.Fatalf("repeated parameter returned %d bytes, err = %v; want original admission error", len(got), err)
	}
	if used != 0 {
		t.Fatalf("used = %d after refusal", used)
	}

	if err := ValidateArgsContext(ctx, single, args); err != nil {
		t.Fatal(err)
	}
	if used != 0 {
		t.Fatalf("used = %d after validation", used)
	}

	if _, _, err := SubstituteArgsContext(ctx, "SELECT 'a'\n$1", args); err == nil {
		t.Fatal("expected a shape failure")
	}
	if used != 0 {
		t.Fatalf("used = %d after shape failure", used)
	}
}

// Boundary cases: each either keeps every template token intact or is
// refused. None may produce a statement whose tokens differ from the
// template's with each $n replaced by one literal.
func TestSubstituteArgsBoundaries(t *testing.T) {
	accepted := map[string]string{
		"SELECT $1'x'":   `SELECT TRUE'x'`,
		"SELECT ($1)":    "SELECT (TRUE)",
		"SELECT $1::int": "SELECT TRUE::int",
		"SELECT $1..":    "SELECT TRUE..",
		"SELECT x-$1":    "SELECT x-TRUE",
		"SELECT $1\n--":  "SELECT TRUE\n--",
	}
	for tmpl, want := range accepted {
		got, err := SubstituteArgs(tmpl, []any{true})
		if err != nil || got != want {
			t.Errorf("SubstituteArgs(%q) = %q, %v; want %q", tmpl, got, err, want)
		}
	}
	refused := []struct {
		tmpl string
		arg  any
	}{
		{"SELECT 1$1", 2},
		{"SELECT $1e5", 2},
		{"SELECT $1.5", 2},
		{"SELECT x.$1", 2},
		{"SELECT .$1", 2},
		{"SELECT $1abc", true},
		{"SELECT $1$", true},
		{"SELECT $1\n'b'", "a"},
		{"SELECT 'a'\n$1", "b"},
		{"SELECT 'a' -- c\n$1", "b"},
		{"SELECT U&$1", "x"},
	}
	for _, tc := range refused {
		if got, err := SubstituteArgs(tc.tmpl, []any{tc.arg}); err == nil {
			t.Errorf("SubstituteArgs(%q, %v) = %q, want a refusal", tc.tmpl, tc.arg, got)
		}
	}
}

func FuzzSubstituteArgs(f *testing.F) {
	seeds := []string{
		"SELECT $1", "SELECT $1, $2", "SELECT 5-$1", "SELECT 1$1", "SELECT $1e5", "SELECT $1.5",
		"SELECT $1\n'b'", "SELECT 'a'\n$1", "SELECT $1'x'", "SELECT U&$1", "SELECT $1x",
		"SELECT '$1', $1", `SELECT E'\'', $1`, "SELECT $$ $1 $$, $2", "SELECT 1 /* /* */ $1 */, $2",
		"SELECT 1 -- $1\r, $2", "SELECT t$1, $1", "SELECT\u00a0$1", "SELECT $1 FROM t WHERE x = ?",
		"SELECT $1--", "SELECT $1/", "SELECT -$1", "SELECT $1::BLOB",
	}
	for _, s := range seeds {
		f.Add(s, "o'b -- /* $1 \u00a0", int64(-3), 1.5, []byte{0, '\'', '\\'})
	}
	f.Fuzz(func(t *testing.T, tmpl, s string, i int64, fl float64, b []byte) {
		args := []any{s, i, fl, b, nil, true}
		out, err := SubstituteArgs(tmpl, args)
		if err != nil {
			if _, ok := err.(*ParamError); !ok {
				t.Fatalf("error %T is not a *ParamError", err)
			}
			return
		}
		if NormalizeUnicodeSpaces(out) != out {
			t.Fatalf("output is not stable under the engine's Unicode-space rewrite: %q", out)
		}
		tt, err := LexSQL(NormalizeUnicodeSpaces(tmpl))
		if err != nil {
			t.Fatalf("accepted a template the lexer rejects: %q", tmpl)
		}
		ot, err := LexSQL(out)
		if err != nil {
			t.Fatalf("output does not lex: %q -> %q: %v", tmpl, out, err)
		}
		// Independent reconstruction: template tokens in order, with each
		// $n replaced by the standalone tokens of its literal.
		var want []TokenKind
		var wantText []string
		norm := NormalizeUnicodeSpaces(tmpl)
		for _, tok := range tt {
			if tok.Kind != TokParam {
				want = append(want, tok.Kind)
				wantText = append(wantText, norm[tok.Start:tok.End])
				continue
			}
			n, err := PositionalParamNumber(norm[tok.Start:tok.End])
			if err != nil || n < 1 || n > len(args) {
				t.Fatalf("accepted an invalid parameter in %q", tmpl)
			}
			lit, err := FormatArgLiteral(args[n-1])
			if err != nil {
				t.Fatalf("accepted an argument that does not format: %v", err)
			}
			lt, err := LexSQL(lit.Text)
			if err != nil {
				t.Fatalf("literal does not lex: %q", lit.Text)
			}
			for _, x := range lt {
				want = append(want, x.Kind)
				wantText = append(wantText, lit.Text[x.Start:x.End])
			}
		}
		if len(ot) != len(want) {
			t.Fatalf("token count %d, want %d: %q -> %q", len(ot), len(want), tmpl, out)
		}
		for k, tok := range ot {
			if tok.Kind != want[k] || out[tok.Start:tok.End] != wantText[k] {
				t.Fatalf("token %d = %v %q, want %v %q: %q -> %q", k, tok.Kind, out[tok.Start:tok.End], want[k], wantText[k], tmpl, out)
			}
			switch tok.Kind {
			case TokParam, TokNamedParam, TokQuestionParam, TokUnicodeString, TokUnicodeIdent:
				t.Fatalf("output keeps a parameter or U& token: %q", out)
			}
		}
	})
}
