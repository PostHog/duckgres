package pgparse

import (
	"errors"
	"strings"
	"testing"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// emptyValueStatements parse cleanly, but each carries an empty string literal
// in a field the deparser requires to be non-empty. Deparse must refuse them
// wherever they appear in the tree.
func emptyValueStatements() map[string]string {
	base := map[string]string{
		"alter_subscription_connection": "ALTER SUBSCRIPTION s CONNECTION ''",
		"prepare_transaction":           "PREPARE TRANSACTION ''",
		"commit_prepared":               "COMMIT PREPARED ''",
		"rollback_prepared":             "ROLLBACK PREPARED ''",
		"load":                          "LOAD ''",
		"alter_type_add_value":          "ALTER TYPE e ADD VALUE ''",
		"alter_type_add_value_before":   "ALTER TYPE e ADD VALUE '' BEFORE 'a'",
		"alter_type_rename_value":       "ALTER TYPE e RENAME VALUE 'a' TO ''",
		"create_conversion_for":         "CREATE CONVERSION c FOR '' TO 'UTF8' FROM f",
		"create_conversion_to":          "CREATE CONVERSION c FOR 'UTF8' TO '' FROM f",
	}
	out := make(map[string]string, len(base)*3+1)
	for name, stmt := range base {
		out[name] = stmt
		out[name+"/second_in_batch"] = "SELECT 1; " + stmt
	}
	// A BEGIN ATOMIC routine body is the one place the grammar nests these
	// statements inside another statement.
	for name, stmt := range base {
		out[name+"/begin_atomic"] = "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; " + stmt + "; END"
	}
	out["load/procedure_body"] = "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC LOAD ''; END"
	return out
}

func TestDeparseRejectsEmptyRequiredValues(t *testing.T) {
	for name, sql := range emptyValueStatements() {
		t.Run(name, func(t *testing.T) {
			tree, err := Parse(sql)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			out, err := Deparse(tree)
			if err == nil {
				t.Fatalf("Deparse accepted the tree: %q", out)
			}
			if !errors.Is(err, ErrInvalidDeparse) || !IsTerminal(err) {
				t.Fatalf("err = %v (%T), want ErrInvalidDeparse", err, err)
			}
			if code, ok := SQLState(err); !ok || code != "42601" {
				t.Fatalf("SQLState = %q, %v; want 42601", code, ok)
			}
			if strings.Contains(err.Error(), "''") {
				t.Fatalf("rejection should describe the problem, not echo the statement: %q", err)
			}
		})
	}
}

// The same statement families with their values present, and the forms that
// legitimately leave the checked fields unset, must keep deparsing.
func TestDeparseKeepsStatementsWithValues(t *testing.T) {
	for _, sql := range []string{
		"ALTER TYPE e ADD VALUE 'foo'",
		"ALTER TYPE e ADD VALUE IF NOT EXISTS 'foo' AFTER 'bar'",
		"ALTER TYPE e RENAME VALUE 'a' TO 'b'",
		"ALTER SUBSCRIPTION s ENABLE",
		"ALTER SUBSCRIPTION s DISABLE",
		"ALTER SUBSCRIPTION s REFRESH PUBLICATION",
		"ALTER SUBSCRIPTION s CONNECTION 'host=example dbname=x'",
		"BEGIN",
		"COMMIT",
		"ROLLBACK",
		"START TRANSACTION READ ONLY",
		"SAVEPOINT sp",
		"ROLLBACK TO SAVEPOINT sp",
		"RELEASE SAVEPOINT sp",
		"PREPARE TRANSACTION 'tx1'",
		"COMMIT PREPARED 'tx1'",
		"ROLLBACK PREPARED 'tx1'",
		"LOAD 'auto_explain'",
		"CREATE CONVERSION c FOR 'LATIN1' TO 'UTF8' FROM f",
		"COMMENT ON TABLE t IS ''",
		"NOTIFY ch, ''",
		"SELECT ''",
		"SELECT '' AS x, '' = ''",
		"CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END",
		"INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = excluded.a RETURNING *",
	} {
		tree, err := Parse(sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", sql, err)
		}
		if _, err := Deparse(tree); err != nil {
			t.Fatalf("Deparse(%q): %v", sql, err)
		}
	}
}

func intConst(v int64) *pg_query.Node { return pg_query.MakeAConstIntNode(v, 0) }

func selectTree(stmt *pg_query.SelectStmt) *pg_query.ParseResult {
	return &pg_query.ParseResult{Stmts: []*pg_query.RawStmt{{
		Stmt: &pg_query.Node{Node: &pg_query.Node_SelectStmt{SelectStmt: stmt}},
	}}}
}

func exprTree(e *pg_query.Node) *pg_query.ParseResult {
	return selectTree(&pg_query.SelectStmt{TargetList: []*pg_query.Node{pg_query.MakeResTargetNodeWithVal(e, 0)}})
}

func plusChain(n int) *pg_query.Node {
	e := intConst(1)
	for i := 0; i < n; i++ {
		e = pg_query.MakeAExprNode(pg_query.A_Expr_Kind_AEXPR_OP, []*pg_query.Node{pg_query.MakeStrNode("+")}, e, intConst(1), 0)
	}
	return e
}

func unionChain(n int) *pg_query.SelectStmt {
	leaf := func() *pg_query.SelectStmt {
		return &pg_query.SelectStmt{TargetList: []*pg_query.Node{pg_query.MakeResTargetNodeWithVal(intConst(1), 0)}}
	}
	s := leaf()
	for i := 0; i < n; i++ {
		s = &pg_query.SelectStmt{Op: pg_query.SetOperation_SETOP_UNION, All: true, Larg: s, Rarg: leaf()}
	}
	return s
}

// Trees built by transforms are not bounded by the parser, so Deparse bounds
// them itself.
func TestDeparseRejectsTreesDeeperThanTheLimit(t *testing.T) {
	for name, tree := range map[string]*pg_query.ParseResult{
		"expression": exprTree(plusChain(maxDeparseDepth)),
		"set_ops":    selectTree(unionChain(maxDeparseDepth)),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Deparse(tree)
			assertTooComplex(t, err)
		})
	}
}

func TestDeparseAcceptsModeratelyDeepBuiltTrees(t *testing.T) {
	for name, tree := range map[string]*pg_query.ParseResult{
		"expression": exprTree(plusChain(1000)),
		"set_ops":    selectTree(unionChain(1000)),
	} {
		if _, err := Deparse(tree); err != nil {
			t.Fatalf("%s: Deparse: %v", name, err)
		}
	}
}

func TestDeparseRejectsCycles(t *testing.T) {
	expr := &pg_query.A_Expr{Kind: pg_query.A_Expr_Kind_AEXPR_OP, Name: []*pg_query.Node{pg_query.MakeStrNode("+")}, Rexpr: intConst(1)}
	node := &pg_query.Node{Node: &pg_query.Node_AExpr{AExpr: expr}}
	expr.Lexpr = node // the expression contains itself

	_, err := Deparse(exprTree(node))
	if !errors.Is(err, ErrInvalidDeparse) {
		t.Fatalf("err = %v, want ErrInvalidDeparse for a cyclic tree", err)
	}
}

// A subtree referenced from two places is a DAG, not a cycle: transforms reuse
// nodes (e.g. VALUES items copied into a rewritten upsert), so it must pass.
func TestDeparseAcceptsSharedSubtrees(t *testing.T) {
	shared := plusChain(3)
	tree := selectTree(&pg_query.SelectStmt{TargetList: []*pg_query.Node{
		pg_query.MakeResTargetNodeWithVal(shared, 0),
		pg_query.MakeResTargetNodeWithVal(shared, 0),
	}})
	if _, err := Deparse(tree); err != nil {
		t.Fatalf("Deparse: %v", err)
	}
}

func TestDeparseBoundsTotalWork(t *testing.T) {
	defer func(limit int) { deparseMessageLimit = limit }(deparseMessageLimit)
	deparseMessageLimit = 1 << 16

	// Each level references the previous one twice, so a walk (and the
	// serialized form) doubles per level while the tree stays shallow.
	e := intConst(1)
	for i := 0; i < 40; i++ {
		e = pg_query.MakeAExprNode(pg_query.A_Expr_Kind_AEXPR_OP, []*pg_query.Node{pg_query.MakeStrNode("+")}, e, e, 0)
	}
	_, err := Deparse(exprTree(e))
	assertTooComplex(t, err)
}

// The walker skips map fields; this pins that no message reachable from a
// parse tree has one, so nothing is silently left unvalidated.
func TestParseTreeSchemaHasNoMapFields(t *testing.T) {
	seen := map[protoreflect.FullName]bool{}
	queue := []protoreflect.MessageDescriptor{(&pg_query.ParseResult{}).ProtoReflect().Descriptor()}
	for len(queue) > 0 {
		md := queue[0]
		queue = queue[1:]
		if seen[md.FullName()] {
			continue
		}
		seen[md.FullName()] = true
		fields := md.Fields()
		for i := 0; i < fields.Len(); i++ {
			f := fields.Get(i)
			if f.IsMap() {
				t.Fatalf("%s has map field %s; validateForDeparse must walk it", md.FullName(), f.Name())
			}
			if f.Message() != nil {
				queue = append(queue, f.Message())
			}
		}
	}
	if len(seen) < 100 {
		t.Fatalf("walked only %d message types; schema traversal is broken", len(seen))
	}
}

func TestDeparseNilTree(t *testing.T) {
	if _, err := Deparse(nil); err != nil {
		t.Fatalf("Deparse(nil): %v", err)
	}
}
