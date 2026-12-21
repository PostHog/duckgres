package transform

import (
	"errors"
	"testing"

	pg_query "github.com/pganalyze/pg_query_go/v18"

	"github.com/posthog/duckgres/internal/pgparse"
)

// deepExpr is deeper than the deparser accepts. Only a transform can build
// such a tree (the parser refuses one), so this stands in for a rewrite that
// deepens its input.
func deepExpr() *pg_query.Node {
	e := pg_query.MakeAConstIntNode(1, 0)
	for i := 0; i < 10001; i++ {
		e = pg_query.MakeAExprNode(pg_query.A_Expr_Kind_AEXPR_OP, []*pg_query.Node{pg_query.MakeStrNode("+")}, e, pg_query.MakeAConstIntNode(1, 0), 0)
	}
	return e
}

func mustParse(t *testing.T, sql string) *pg_query.ParseResult {
	t.Helper()
	tree, err := pgparse.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	return tree
}

func TestExpandArrayReturnsParserRejection(t *testing.T) {
	tree := mustParse(t, "SELECT (information_schema._pg_expandarray(a)).n FROM t")
	sel := tree.Stmts[0].Stmt.GetSelectStmt()
	call := sel.TargetList[0].GetResTarget().Val.GetAIndirection().Arg.GetFuncCall()
	call.Args[0] = deepExpr()

	changed, err := NewExpandArrayTransform().Transform(tree, &Result{})
	if !errors.Is(err, pgparse.ErrQueryTooComplex) {
		t.Fatalf("Transform = %v, %v; want the 54001 rejection", changed, err)
	}
}

func TestWritableCTENeverSubstitutesStarForARejectedColumn(t *testing.T) {
	for _, sql := range []string{
		"WITH u AS (UPDATE t SET a = 1 WHERE id = 2 RETURNING a) SELECT * FROM u",
		"WITH d AS (DELETE FROM t WHERE id = 2 RETURNING a) SELECT * FROM d",
	} {
		tree := mustParse(t, sql)
		cte := tree.Stmts[0].Stmt.GetSelectStmt().WithClause.Ctes[0].GetCommonTableExpr()
		var returning []*pg_query.Node
		if u := cte.Ctequery.GetUpdateStmt(); u != nil {
			returning = u.GetReturningClause().GetExprs()
		} else {
			returning = cte.Ctequery.GetDeleteStmt().GetReturningClause().GetExprs()
		}
		returning[0].GetResTarget().Val = deepExpr()

		// The RETURNING capture itself must fail rather than select *.
		wcte := NewWritableCTETransform()
		var selectSQL string
		var err error
		if u := cte.Ctequery.GetUpdateStmt(); u != nil {
			selectSQL, err = wcte.updateToSelect(u, map[string]string{})
		} else {
			selectSQL, err = wcte.deleteToSelect(cte.Ctequery.GetDeleteStmt(), map[string]string{})
		}
		if !errors.Is(err, pgparse.ErrQueryTooComplex) {
			t.Fatalf("%s: RETURNING capture = %q, %v; want the 54001 rejection", sql, selectSQL, err)
		}

		// And the whole rewrite reports it without producing statements.
		result := &Result{}
		_, err = wcte.Transform(tree, result)
		if err == nil {
			err = result.Error
		}
		if !errors.Is(err, pgparse.ErrQueryTooComplex) {
			t.Fatalf("%s: err = %v, statements %q; want the 54001 rejection", sql, err, result.Statements)
		}
		for _, stmt := range result.Statements {
			t.Fatalf("%s: produced statements despite the rejection: %q", sql, stmt)
		}
	}
}
