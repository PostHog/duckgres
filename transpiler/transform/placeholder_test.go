package transform

import (
	"testing"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/posthog/duckgres/server/sqlcore"
)

func collect(t *testing.T, sql string) (ParamInfo, error) {
	t.Helper()
	tree, err := pg_query.Parse(sql, pg_query.ParseDefault)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	return CollectParams(tree)
}

func TestCollectParamsOuterScope(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want int
	}{
		{"none", "SELECT 1", 0},
		{"where", "SELECT * FROM t WHERE a = $1 AND b = $3", 3},
		{"greatest/least", "SELECT GREATEST($1, $2), LEAST($3, 1)", 3},
		{"array constructor", "SELECT ARRAY[$1, $2]", 2},
		{"table function", "SELECT * FROM generate_series($1, $2)", 2},
		{"aggregate filter", "SELECT count(*) FILTER (WHERE x > $1) FROM t", 1},
		{"window frame", "SELECT sum(x) OVER (ORDER BY y ROWS BETWEEN $1 PRECEDING AND CURRENT ROW) FROM t", 1},
		{"on conflict", "INSERT INTO t (a, b) VALUES ($1, $2) ON CONFLICT (a) DO UPDATE SET b = $3 WHERE t.b <> $4", 4},
		{"explain", "EXPLAIN SELECT * FROM t WHERE a = $2", 2},
		{"create table as", "CREATE TABLE t2 AS SELECT * FROM t WHERE a = $1", 1},
		{"declare cursor", "DECLARE c CURSOR FOR SELECT * FROM t WHERE a = $1", 1},
		{"writable cte", "WITH u AS (UPDATE t SET a = $1 WHERE b = $2 RETURNING *) SELECT * FROM u WHERE c = $3", 3},
		{"subquery and cte", "WITH c AS (SELECT $1 AS x) SELECT (SELECT $2) FROM c WHERE x IN (SELECT $3)", 3},
		{"case and coalesce", "SELECT CASE WHEN $1 THEN COALESCE($2, $3) ELSE NULLIF($4, $5) END", 5},
		{"limit and offset", "SELECT * FROM t LIMIT $1 OFFSET $2", 2},
		{"type cast and array subscript", "SELECT ($1::int[])[$2]", 2},
		{"row comparison and in list", "SELECT (a, b) = ($1, $2), c IN ($3, $4) FROM t", 4},
		{"between and like", "SELECT a BETWEEN $1 AND $2, b LIKE $3 ESCAPE $4 FROM t", 4},
		{"values", "VALUES ($1, $2), ($3, $4)", 4},
		{"update from", "UPDATE t SET a = s.a FROM s WHERE s.id = $1", 1},
		{"delete using", "DELETE FROM t USING s WHERE s.id = t.id AND s.x = $2", 2},
		{"merge", "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = $1 WHEN NOT MATCHED THEN INSERT VALUES ($2)", 2},
		{"set operation", "SELECT $1 UNION ALL SELECT $2 EXCEPT SELECT $3", 3},
		{"lateral join", "SELECT * FROM t CROSS JOIN LATERAL (SELECT $1 AS x) l JOIN u ON u.a = $2", 2},
		{"order by and group by", "SELECT a FROM t GROUP BY a HAVING count(*) > $1 ORDER BY a <-> $2", 2},
		{"multiple statements", "SELECT $1; SELECT $2", 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			info, err := collect(t, tt.sql)
			if err != nil {
				t.Fatalf("CollectParams(%q): %v", tt.sql, err)
			}
			if info.MaxOuter != tt.want || info.HasInnerScope {
				t.Fatalf("CollectParams(%q) = %+v, want MaxOuter %d and no inner scope", tt.sql, info, tt.want)
			}
		})
	}
}

func TestCollectParamsInnerScopes(t *testing.T) {
	tests := []struct {
		name      string
		sql       string
		wantOuter int
	}{
		{"prepare body", "PREPARE p(int) AS SELECT $1", 0},
		{"execute arguments", "EXECUTE p($1, $2)", 0},
		{"function body", "CREATE FUNCTION f(int) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT $1; END", 0},
		{"outer next to prepare", "SELECT $1; PREPARE p AS SELECT $2", 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			info, err := collect(t, tt.sql)
			if err != nil {
				t.Fatalf("CollectParams(%q): %v", tt.sql, err)
			}
			if info.MaxOuter != tt.wantOuter || !info.HasInnerScope {
				t.Fatalf("CollectParams(%q) = %+v, want MaxOuter %d with an inner scope", tt.sql, info, tt.wantOuter)
			}
		})
	}
}

func TestCollectParamsRejects(t *testing.T) {
	tests := []struct {
		sql  string
		code string
	}{
		{"SELECT $0", "42P02"},
		{"PREPARE p AS SELECT $0", "42P02"},
		{"SELECT $32768", "08P01"},
		{"SELECT $2147483647", "08P01"},
	}
	for _, tt := range tests {
		_, err := collect(t, tt.sql)
		pe, ok := err.(*sqlcore.ParamError)
		if !ok || pe.Code != tt.code {
			t.Errorf("CollectParams(%q) err = %v, want SQLSTATE %s", tt.sql, err, tt.code)
		}
	}
	// A number beyond int32 never reaches the tree: the parser refuses it,
	// and callers count with the lexer instead.
	for _, sql := range []string{"SELECT $2147483648", "SELECT $99999999999"} {
		if _, err := pg_query.Parse(sql, pg_query.ParseDefault); err == nil {
			t.Errorf("parse %q succeeded, want a syntax error", sql)
		}
	}
	if info, err := collect(t, "SELECT $32767"); err != nil || info.MaxOuter != 32767 {
		t.Fatalf("CollectParams($32767) = %+v, %v", info, err)
	}
}

func TestCollectParamsNilTree(t *testing.T) {
	if info, err := CollectParams(nil); err != nil || info != (ParamInfo{}) {
		t.Fatalf("CollectParams(nil) = %+v, %v", info, err)
	}
}
