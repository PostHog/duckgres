package sqlcore

import (
	"reflect"
	"testing"
)

func kindsOf(t *testing.T, s string) []TokenKind {
	t.Helper()
	toks, err := LexSQL(s)
	if err != nil {
		t.Fatalf("LexSQL(%q): %v", s, err)
	}
	kinds := make([]TokenKind, len(toks))
	for i, tok := range toks {
		kinds[i] = tok.Kind
	}
	return kinds
}

func TestLexSQLTokenKinds(t *testing.T) {
	const (
		I  = TokIdent
		QI = TokQuotedIdent
		UI = TokUnicodeIdent
		S  = TokString
		ES = TokEscapeString
		PS = TokPrefixedString
		US = TokUnicodeString
		DS = TokDollarString
		N  = TokNumber
		P  = TokParam
		NP = TokNamedParam
		QP = TokQuestionParam
		X  = TokPunct
	)
	tests := []struct {
		in   string
		want []TokenKind
	}{
		{"SELECT $1", []TokenKind{I, P}},
		{"SELECT '$1'", []TokenKind{I, S}},
		{"SELECT 'a''$1'", []TokenKind{I, S}},
		{`SELECT E'it\'s $1'`, []TokenKind{I, ES}},
		{`SELECT e'\\', $1`, []TokenKind{I, ES, X, P}},
		{"SELECT b'101', X'ff', n'x'", []TokenKind{I, PS, X, PS, X, PS}},
		{"SELECT U&'x', U&\"y\"", []TokenKind{I, US, X, UI}},
		{"SELECT $$ $1 $$, $tag$ $1 $tag$", []TokenKind{I, DS, X, DS}},
		{`SELECT "a""$1"`, []TokenKind{I, QI}},
		{"SELECT 1 /* a /* b */ $1 */ , $2", []TokenKind{I, N, X, P}},
		{"SELECT 1 -- $1\n, $2", []TokenKind{I, N, X, P}},
		{"SELECT 1 -- $1\r, $2", []TokenKind{I, N, X, P}},
		{"SELECT t$1, a$b$c", []TokenKind{I, I, X, I}},
		{"SELECT ?, ?1, $name, $é", []TokenKind{I, QP, X, QP, X, NP, X, NP}},
		{"SELECT $1_0, $01", []TokenKind{I, P, X, P}},
		{"SELECT $1e5", []TokenKind{I, P, I}},
		{"SELECT 1.5e-07, .5, 1_000, 1..2", []TokenKind{I, N, X, N, X, N, X, N, X, N}},
		{"SELECT 0x1F", []TokenKind{I, N, I}},
		{"SELECT 1e'x'", []TokenKind{I, N, ES}},
		{"SELECT 'a'\n'b'", []TokenKind{I, S}},
		{"SELECT 'a' -- c\n  'b'", []TokenKind{I, S}},
		{"SELECT 'a' 'b'", []TokenKind{I, S, S}},
		{"SELECT 5--3", []TokenKind{I, N}},
		{"SELECT $ 1", []TokenKind{I, X, N}},
	}
	for _, tt := range tests {
		if got := kindsOf(t, tt.in); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("LexSQL(%q) kinds = %v, want %v", tt.in, got, tt.want)
		}
	}
}

func TestLexSQLContinuationSpan(t *testing.T) {
	toks, err := LexSQL("SELECT 'a'\n'b', 1")
	if err != nil {
		t.Fatal(err)
	}
	if toks[1].Kind != TokString || !toks[1].Continued || toks[1].Start != 7 || toks[1].End != 14 {
		t.Fatalf("continued string token = %+v", toks[1])
	}
}

func TestLexSQLRejects(t *testing.T) {
	for _, in := range []string{
		"SELECT 'abc",
		`SELECT E'abc\'`,
		`SELECT E'abc\`,
		`SELECT "abc`,
		`SELECT U&"abc`,
		"SELECT U&'abc",
		"SELECT b'01",
		"SELECT $$abc",
		"SELECT $tag$abc$tag",
		"SELECT $a$b",
		"SELECT 1 /* abc",
		"SELECT 1 /* /* */",
		"SELECT 1\x00",
		"SELECT '\xff'",
		"SELECT \xc3",
	} {
		if toks, err := LexSQL(in); err == nil {
			t.Errorf("LexSQL(%q) = %v, want an error", in, toks)
		}
	}
}

func TestNormalizeUnicodeSpaces(t *testing.T) {
	tests := []struct{ in, want string }{
		{"SELECT\u00a0$1", "SELECT $1"},
		{"SELECT\u2003$1\u3000", "SELECT $1 "},
		{"SELECT\ufeff1, 2", "SELECT 1, 2"},
		{"SELECT 'a\u00a0b', 1", "SELECT 'a\u00a0b', 1"},
		{"SELECT \"a\u00a0b\", 1", "SELECT \"a\u00a0b\", 1"},
		{"SELECT $$a\u00a0b$$, 1", "SELECT $$a\u00a0b$$, 1"},
		{"SELECT 1 -- a\u00a0b\n, 2", "SELECT 1 -- a\u00a0b\n, 2"},
		{"SELECT x", "SELECT x"},
	}
	for _, tt := range tests {
		if got := NormalizeUnicodeSpaces(tt.in); got != tt.want {
			t.Errorf("NormalizeUnicodeSpaces(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestScanParams(t *testing.T) {
	ok := map[string]int{
		"SELECT 1":                        0,
		"SELECT $1, $3":                   3,
		"SELECT '$9', $1":                 1,
		`SELECT E'\'$9', $1`:              1,
		"SELECT $$ $9 $$, $1":             1,
		"SELECT 1 /* /* */ $9 */, $1":     1,
		"SELECT 1 -- x\r, $2":             2,
		"SELECT t$9, $1 FROM x":           1,
		"SELECT\u00a0$4":                  4,
		"SELECT $2147483647":              2147483647,
		"SELECT \"$9\" FROM t WHERE $1":   1,
		"SELECT b'1'\n'0', $1":            1,
		"SELECT $1 AS e5, $2e5":           2,
		"SELECT 1 -- $9 at end of input":  0,
		"SELECT 1 /* nested /* $9 */ */ ": 0,
	}
	for q, want := range ok {
		got, err := ScanParams(q)
		if err != nil || got != want {
			t.Errorf("ScanParams(%q) = %d, %v; want %d", q, got, err, want)
		}
	}
	bad := map[string]string{
		"SELECT ?":            "42601",
		"SELECT ?1":           "42601",
		"SELECT $a":           "42601",
		"SELECT $0":           "42P02",
		"SELECT $01":          "42601",
		"SELECT $1_0":         "42601",
		"SELECT $2147483648":  "42P02",
		"SELECT $99999999999": "42P02",
		"SELECT 'x":           "42601",
		"SELECT U&'x'":        "0A000",
		"SELECT '\xff'":       "22021",
		"SELECT 1\x00":        "22021",
	}
	for q, code := range bad {
		_, err := ScanParams(q)
		pe, isPE := err.(*ParamError)
		if !isPE || pe.Code != code {
			t.Errorf("ScanParams(%q) err = %v, want SQLSTATE %s", q, err, code)
		}
	}
}

func TestValidateParamRefs(t *testing.T) {
	if err := ValidateParamRefs("SELECT $1, $2", 2, false); err != nil {
		t.Fatalf("in range: %v", err)
	}
	if err := ValidateParamRefs("SELECT $3", 2, false); err == nil {
		t.Fatal("$3 with 2 slots accepted")
	}
	if err := ValidateParamRefs("SELECT $1", 0, false); err == nil {
		t.Fatal("$1 with no slots accepted")
	}
	if err := ValidateParamRefs("PREPARE p AS SELECT $1", 0, true); err != nil {
		t.Fatalf("inner-scope $1 with allowUnbound: %v", err)
	}
	if err := ValidateParamRefs("PREPARE p AS SELECT ?", 0, true); err == nil {
		t.Fatal("? accepted with allowUnbound")
	}
	if err := ValidateParamRefs("SELECT '?', \"?\" -- ?", 0, false); err != nil {
		t.Fatalf("? inside string, identifier and comment: %v", err)
	}
}
