package flightclient

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"math"
	"math/big"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
	"github.com/posthog/duckgres/server/sqlcore"
)

// These tests run substituted statements on a real DuckDB (the engine the
// workers run) and compare against DuckDB's own prepared-statement binding,
// so they encode the engine's semantics rather than assumptions about them.

func openEngine(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// engineParamCount prepares q natively and returns DuckDB's parameter count.
func engineParamCount(t *testing.T, db *sql.DB, q string) (int, error) {
	t.Helper()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	n := 0
	var prepErr error
	err = conn.Raw(func(dc any) error {
		st, err := dc.(driver.Conn).Prepare(q)
		if err != nil {
			prepErr = err
			return nil
		}
		n = st.NumInput()
		return st.Close()
	})
	if err != nil {
		t.Fatalf("raw conn: %v", err)
	}
	return n, prepErr
}

// The lexer's parameter count matches the engine's for every statement the
// engine can prepare, and the lexer refuses every statement the engine
// cannot lex. Statements use $1..$n without gaps so the engine's count (the
// number of distinct parameters) equals the highest number.
func TestLexerParamCountMatchesEngine(t *testing.T) {
	db := openEngine(t)
	agree := []string{
		"SELECT 1",
		"SELECT $1",
		"SELECT $1, $2, $1",
		"SELECT '$1', $1",
		"SELECT 'it''s $2', $1",
		`SELECT E'it\'s $2', $1`,
		`SELECT E'\\', $1`,
		"SELECT $$ $2 $$, $1",
		"SELECT $tag$ $2 $tag$, $1",
		"SELECT $a1$ $2 $a1$, $1",
		`SELECT "$2" FROM (SELECT 1 AS "$2") WHERE $1`,
		"SELECT 1 /* $2 */, $1",
		"SELECT 1 /* outer /* inner */ $2 */, $1",
		"SELECT 1 -- $2\n, $1",
		"SELECT 1 -- comment\r, $1",
		"SELECT t$1 FROM (SELECT 1 AS t$1)",
		"SELECT b'101', x'ff', n'x', $1",
		"SELECT 'a'\n'b', $1",
		"SELECT 'a' -- c\n'b', $1",
		"SELECT\u00a0$1",
		"SELECT $1\u3000",
		"SELECT $1e5",
		"SELECT $1 AS c, 0x1F",
		"PREPARE p AS SELECT $1",
	}
	for _, q := range agree {
		got, err := sqlcore.ScanParams(q)
		if err != nil {
			t.Errorf("ScanParams(%q): %v", q, err)
			continue
		}
		want, perr := engineParamCount(t, db, q)
		if perr != nil {
			t.Errorf("engine cannot prepare %q: %v", q, perr)
			continue
		}
		// PREPARE's body is an independent scope the engine binds itself.
		if q == "PREPARE p AS SELECT $1" {
			want = 1
		}
		if got != want {
			t.Errorf("ScanParams(%q) = %d, engine counts %d", q, got, want)
		}
	}

	// Input the engine cannot lex: the lexer refuses it too.
	for _, q := range []string{
		"SELECT 'abc", `SELECT "abc`, "SELECT $$abc", "SELECT 1 /* x", "SELECT 1 /* /* */",
		"SELECT $a$b", `SELECT E'\'`, "SELECT U&'x'", `SELECT U&"x"`,
	} {
		if _, err := sqlcore.ScanParams(q); err == nil {
			t.Errorf("ScanParams(%q) accepted input the engine rejects", q)
		}
		if _, perr := engineParamCount(t, db, q); perr == nil {
			t.Errorf("engine unexpectedly prepared %q", q)
		}
	}

	// Placeholder forms the engine binds but substitution does not support:
	// refused, never miscounted.
	for _, q := range []string{"SELECT ?", "SELECT ?1", "SELECT $1, ?", "SELECT $name", "SELECT $0", "SELECT 1<?"} {
		if _, err := sqlcore.ScanParams(q); err == nil {
			t.Errorf("ScanParams(%q) accepted an unsupported placeholder", q)
		}
		if n, perr := engineParamCount(t, db, q); perr != nil || n == 0 {
			t.Errorf("engine count for %q = %d (%v), want a parameter", q, n, perr)
		}
	}
}

// Substituted statements return exactly what DuckDB's native binding returns
// for the same template and arguments.
func TestSubstitutionMatchesEngineBinding(t *testing.T) {
	db := openEngine(t)
	stringValues := []any{
		"plain", "", "o'brien", "''", `back\slash`, `trailing\`, "-- not a comment", "/* not a comment */",
		"$1 $2 ? $$ $tag$", "line\nbreak\rcarriage", "nbsp\u00a0and\u3000ideographic", "U&'x'", `E'\''`,
		"x' OR '1'='1", "unicode é ✓ 𝄞",
	}
	cases := []struct {
		template string
		args     []any
	}{
		{"SELECT $1", nil},
		{"SELECT $1 || '|' || $2", []any{"left", "right"}},
		{"SELECT 'lit $1 ?', $1 /* $2 */ -- $2", nil},
		{`SELECT E'\'', $1`, nil},
		{"SELECT $$ $2 $$, $tag$ ? $tag$, $1", nil},
		{"SELECT x FROM (SELECT 1 AS t$1, $1 AS x)", nil},
	}
	for _, c := range cases {
		argSets := [][]any{c.args}
		if c.args == nil {
			argSets = nil
			for _, v := range stringValues {
				argSets = append(argSets, []any{v})
			}
		}
		for _, args := range argSets {
			if c.template == `SELECT E'\'', $1` && args[0] == "nbsp\u00a0and\u3000ideographic" {
				continue // refused; asserted below
			}
			compareWithNativeBinding(t, db, c.template, args)
		}
	}

	// DuckDB rewrites Unicode spaces to ASCII spaces before lexing, and its
	// pass tracks quotes without backslash escapes: after E'\'' it believes
	// it is outside a string where it is not, and would rewrite the spaces
	// inside a later bound value. Substitution detects that its output is
	// not stable under the engine's rewrite and refuses rather than let the
	// value change.
	if _, err := interpolateArgs(`SELECT E'\'', $1`, []any{"nbsp\u00a0and\u3000ideographic"}); !isParamError(err) {
		t.Fatalf("substitution after an escaped quote with Unicode spaces in the value: err = %v, want a refusal", err)
	}

	for _, args := range [][]any{{-3}, {3}, {0}, {int64(math.MinInt64 + 10)}, {int8(-8)}, {uint64(7)}, {-1.5}, {1e21}, {-1e-7}, {float32(-0.25)}} {
		compareWithNativeBinding(t, db, "SELECT 5-$1", args)
		compareWithNativeBinding(t, db, "SELECT -$1", args)
	}
	for _, args := range [][]any{{true}, {false}, {nil}} {
		compareWithNativeBinding(t, db, "SELECT $1 IS NULL, $1 IS TRUE", args)
	}
	for _, args := range [][]any{{[]byte{}}, {[]byte{0x00}}, {[]byte("AB")}, {[]byte{0x27, 0x5c, 0x00, 0xff, 0x2d, 0x2d}}} {
		compareWithNativeBinding(t, db, "SELECT $1::BLOB, octet_length($1::BLOB)", args)
		// A following token applies to the value, never to the literal's type.
		compareWithNativeBinding(t, db, "SELECT $1[1]", args)
	}
	for _, args := range [][]any{{math.NaN()}, {math.Inf(1)}, {float32(math.Inf(-1))}, {[]byte("AB")}} {
		compareWithNativeBinding(t, db, "SELECT $1 precision", args)
	}
}

func compareWithNativeBinding(t *testing.T, db *sql.DB, template string, args []any) {
	t.Helper()
	sub, err := interpolateArgs(template, args)
	if err != nil {
		t.Errorf("interpolateArgs(%q, %#v): %v", template, args, err)
		return
	}
	want, werr := queryRow(db, template, args...)
	got, gerr := queryRow(db, sub)
	if (werr != nil) != (gerr != nil) {
		t.Errorf("%q with %#v: native err %v, substituted err %v (substituted %q)", template, args, werr, gerr, sub)
		return
	}
	if werr != nil {
		return
	}
	if fmt.Sprint(want) != fmt.Sprint(got) {
		t.Errorf("%q with %#v:\n  native      %v\n  substituted %v (%q)", template, args, want, got, sub)
	}
}

// queryRow returns the first row with numbers normalized to float64, so a
// native BIGINT/DOUBLE parameter and an INTEGER/DECIMAL literal compare by
// value.
func queryRow(db *sql.DB, q string, args ...any) ([]any, error) {
	rows, err := db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if !rows.Next() {
		return nil, fmt.Errorf("no rows: %v", rows.Err())
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	for i, v := range vals {
		vals[i] = normalizeNumber(v)
	}
	return vals, rows.Err()
}

func normalizeNumber(v any) any {
	switch n := v.(type) {
	case int8:
		return float64(n)
	case int16:
		return float64(n)
	case int32:
		return float64(n)
	case int64:
		return float64(n)
	case uint8:
		return float64(n)
	case uint16:
		return float64(n)
	case uint32:
		return float64(n)
	case uint64:
		return float64(n)
	case float32:
		return float64(n)
	case *big.Int:
		f, _ := new(big.Float).SetInt(n).Float64()
		return f
	case interface{ Float64() float64 }:
		return n.Float64()
	}
	return v
}

// BLOB arguments round-trip byte for byte, including NUL, quote, backslash
// and high bytes, and an empty value.
func TestBlobArgumentRoundTrip(t *testing.T) {
	db := openEngine(t)
	all := make([]byte, 256)
	for i := range all {
		all[i] = byte(i)
	}
	for _, in := range [][]byte{{}, {0}, []byte("AB"), []byte(`\x41`), all} {
		q, err := interpolateArgs("SELECT $1", []any{in})
		if err != nil {
			t.Fatalf("interpolateArgs: %v", err)
		}
		var out []byte
		if err := db.QueryRow(q).Scan(&out); err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		if !bytes.Equal(out, in) {
			t.Fatalf("blob round-trip: in %x, out %x (query %q)", in, out, q)
		}
	}
}

// Numeric edge values keep their value and never change the expression
// around them.
func TestNumericArgumentRoundTrip(t *testing.T) {
	db := openEngine(t)
	check := func(template string, arg any, want string) {
		t.Helper()
		q, err := interpolateArgs(template, []any{arg})
		if err != nil {
			t.Fatalf("interpolateArgs(%q, %v): %v", template, arg, err)
		}
		var out string
		if err := db.QueryRow("SELECT CAST((" + q[len("SELECT "):] + ") AS VARCHAR)").Scan(&out); err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		if out != want {
			t.Fatalf("%q with %v = %q, want %q (query %q)", template, arg, out, want, q)
		}
	}
	check("SELECT 5-$1", -3, "8")
	check("SELECT 5-$1", int64(-3), "8")
	check("SELECT 5-$1", -1.5, "6.5")
	check("SELECT $1", int64(math.MinInt64), "-9223372036854775808")
	check("SELECT $1", uint64(math.MaxUint64), "18446744073709551615")
	check("SELECT isnan($1)", math.NaN(), "true")
	check("SELECT $1", math.Inf(1), "inf")
	check("SELECT $1", math.Inf(-1), "-inf")
	check("SELECT 1-$1", big.NewInt(-41), "42")
	check("SELECT $1 IS NULL", (*big.Int)(nil), "true")
}
