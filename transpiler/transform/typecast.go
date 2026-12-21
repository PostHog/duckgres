package transform

import (
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
)

// TypeCastTransform converts PostgreSQL-specific type casts to DuckDB equivalents.
// For example: ::pg_catalog.regtype -> ::VARCHAR
// Special case: 'tablename'::regclass -> (SELECT oid FROM pg_class WHERE relname = 'tablename')
type TypeCastTransform struct {
	// TypeMappings maps pg_catalog types to DuckDB types
	TypeMappings map[string]string
}

// NewTypeCastTransform creates a new TypeCastTransform with default mappings.
func NewTypeCastTransform() *TypeCastTransform {
	return &TypeCastTransform{
		TypeMappings: map[string]string{
			"regtype":       "varchar",
			"regnamespace":  "varchar",
			"regproc":       "varchar",
			"regoper":       "varchar",
			"regoperator":   "varchar",
			"regprocedure":  "varchar",
			"regconfig":     "varchar",
			"regdictionary": "varchar",
			"text":          "varchar",
			"json":          "json",
			"jsonb":         "json",
			// Note: regclass is handled specially - converted to subquery lookup
		},
	}
}

func (t *TypeCastTransform) Name() string {
	return "typecast"
}

func (t *TypeCastTransform) Transform(tree *pg_query.ParseResult, result *Result) (bool, error) {
	changed := false

	for _, stmt := range tree.Stmts {
		if stmt.Stmt == nil {
			continue
		}
		t.walkAndTransform(stmt.Stmt, &changed)
	}

	return changed, nil
}

func (t *TypeCastTransform) walkAndTransform(node *pg_query.Node, changed *bool) {
	if node == nil {
		return
	}

	switch n := node.Node.(type) {
	case *pg_query.Node_TypeCast:
		if n.TypeCast != nil && n.TypeCast.TypeName != nil {
			// PG curly-brace array literal cast: '{1,2,3}'::int[] -> ARRAY['1','2','3']::int[].
			// DuckDB cannot parse PG's array_in text form; rewrite the literal to an ARRAY[...]
			// expression and keep the element-wise ::TARGET[] cast.
			if len(n.TypeCast.TypeName.ArrayBounds) > 0 {
				if arrExpr := pgArrayLiteralToArrayExpr(n.TypeCast.Arg); arrExpr != nil {
					n.TypeCast.Arg = arrExpr
					*changed = true
				}
			}
			// Check if this is a pg_catalog type cast
			typeName := n.TypeCast.TypeName
			typeLower := ""

			if len(typeName.Names) >= 2 {
				// Check for pg_catalog.typename pattern
				if first := typeName.Names[0]; first != nil {
					if str := first.GetString_(); str != nil && strings.EqualFold(str.Sval, "pg_catalog") {
						if second := typeName.Names[1]; second != nil {
							if typeStr := second.GetString_(); typeStr != nil {
								typeLower = strings.ToLower(typeStr.Sval)
							}
						}
					}
				}
			} else if len(typeName.Names) == 1 {
				// Single name
				if first := typeName.Names[0]; first != nil {
					if str := first.GetString_(); str != nil {
						typeLower = strings.ToLower(str.Sval)
					}
				}
			}

			// Special handling for ::regclass casts
			// String literal: 'tablename'::regclass -> (SELECT oid FROM pg_class WHERE relname = 'tablename')
			// OID/integer: oid_val::regclass -> (SELECT relname FROM pg_class WHERE oid = oid_val)
			if typeLower == "regclass" {
				// First check if argument is a string literal (table name lookup -> OID)
				if sublink := t.createRegclassFromNameSubquery(n.TypeCast.Arg); sublink != nil {
					node.Node = &pg_query.Node_SubLink{SubLink: sublink}
					*changed = true
					return
				}
				// Check if argument is an integer/OID (OID lookup -> table name, for ::regclass::text pattern)
				if sublink := t.createRegclassFromOidSubquery(n.TypeCast.Arg); sublink != nil {
					node.Node = &pg_query.Node_SubLink{SubLink: sublink}
					*changed = true
					return
				}
				// For other expressions, convert to varchar as fallback
				typeLower = "regclass_fallback"
			}

			// Standard type mapping for other types
			if typeLower == "regclass_fallback" {
				// Fallback for regclass with non-string arguments
				if len(typeName.Names) >= 2 {
					typeName.Names = []*pg_query.Node{
						{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: "varchar"}}},
					}
				} else if len(typeName.Names) == 1 {
					if first := typeName.Names[0]; first != nil {
						if str := first.GetString_(); str != nil {
							str.Sval = "varchar"
						}
					}
				}
				*changed = true
			} else if newType, ok := t.TypeMappings[typeLower]; ok {
				if len(typeName.Names) >= 2 {
					// Replace pg_catalog.typename with just the new type
					typeName.Names = []*pg_query.Node{
						{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: newType}}},
					}
				} else if len(typeName.Names) == 1 {
					if first := typeName.Names[0]; first != nil {
						if str := first.GetString_(); str != nil {
							str.Sval = newType
						}
					}
				}
				*changed = true
			}
			// Recurse into the argument
			t.walkAndTransform(n.TypeCast.Arg, changed)
		}

	case *pg_query.Node_SelectStmt:
		if n.SelectStmt != nil {
			t.walkSelectStmt(n.SelectStmt, changed)
		}

	case *pg_query.Node_FuncCall:
		if n.FuncCall != nil {
			for _, arg := range n.FuncCall.Args {
				t.walkAndTransform(arg, changed)
			}
		}

	case *pg_query.Node_AExpr:
		if n.AExpr != nil {
			t.walkAndTransform(n.AExpr.Lexpr, changed)
			t.walkAndTransform(n.AExpr.Rexpr, changed)
		}

	case *pg_query.Node_AIndirection:
		// Subscript / field access like (expr)[2] — recurse into the base expression
		// so casts inside it (e.g. ('{1,2,3}'::int[])[2]) are still transformed.
		if n.AIndirection != nil {
			t.walkAndTransform(n.AIndirection.Arg, changed)
		}

	case *pg_query.Node_BoolExpr:
		if n.BoolExpr != nil {
			for _, arg := range n.BoolExpr.Args {
				t.walkAndTransform(arg, changed)
			}
		}

	case *pg_query.Node_SubLink:
		if n.SubLink != nil {
			t.walkAndTransform(n.SubLink.Subselect, changed)
			t.walkAndTransform(n.SubLink.Testexpr, changed)
		}

	case *pg_query.Node_ResTarget:
		if n.ResTarget != nil {
			t.walkAndTransform(n.ResTarget.Val, changed)
		}

	case *pg_query.Node_JoinExpr:
		if n.JoinExpr != nil {
			t.walkAndTransform(n.JoinExpr.Larg, changed)
			t.walkAndTransform(n.JoinExpr.Rarg, changed)
			t.walkAndTransform(n.JoinExpr.Quals, changed)
		}

	case *pg_query.Node_CaseExpr:
		if n.CaseExpr != nil {
			t.walkAndTransform(n.CaseExpr.Arg, changed)
			for _, when := range n.CaseExpr.Args {
				t.walkAndTransform(when, changed)
			}
			t.walkAndTransform(n.CaseExpr.Defresult, changed)
		}

	case *pg_query.Node_CaseWhen:
		if n.CaseWhen != nil {
			t.walkAndTransform(n.CaseWhen.Expr, changed)
			t.walkAndTransform(n.CaseWhen.Result, changed)
		}

	case *pg_query.Node_CoalesceExpr:
		if n.CoalesceExpr != nil {
			for _, arg := range n.CoalesceExpr.Args {
				t.walkAndTransform(arg, changed)
			}
		}

	case *pg_query.Node_NullTest:
		if n.NullTest != nil {
			t.walkAndTransform(n.NullTest.Arg, changed)
		}

	case *pg_query.Node_CommonTableExpr:
		if n.CommonTableExpr != nil {
			t.walkAndTransform(n.CommonTableExpr.Ctequery, changed)
		}

	case *pg_query.Node_WithClause:
		if n.WithClause != nil {
			for _, cte := range n.WithClause.Ctes {
				t.walkAndTransform(cte, changed)
			}
		}

	case *pg_query.Node_RangeSubselect:
		if n.RangeSubselect != nil {
			t.walkAndTransform(n.RangeSubselect.Subquery, changed)
		}

	case *pg_query.Node_List:
		if n.List != nil {
			for _, item := range n.List.Items {
				t.walkAndTransform(item, changed)
			}
		}

	case *pg_query.Node_InsertStmt:
		if n.InsertStmt != nil {
			for _, col := range n.InsertStmt.Cols {
				t.walkAndTransform(col, changed)
			}
			t.walkAndTransform(n.InsertStmt.SelectStmt, changed)
		}

	case *pg_query.Node_UpdateStmt:
		if n.UpdateStmt != nil {
			for _, target := range n.UpdateStmt.TargetList {
				t.walkAndTransform(target, changed)
			}
			t.walkAndTransform(n.UpdateStmt.WhereClause, changed)
			for _, from := range n.UpdateStmt.FromClause {
				t.walkAndTransform(from, changed)
			}
		}

	case *pg_query.Node_DeleteStmt:
		if n.DeleteStmt != nil {
			t.walkAndTransform(n.DeleteStmt.WhereClause, changed)
		}

	case *pg_query.Node_SortBy:
		// ORDER BY clause items
		if n.SortBy != nil {
			t.walkAndTransform(n.SortBy.Node, changed)
		}
	}
}

func (t *TypeCastTransform) walkSelectStmt(stmt *pg_query.SelectStmt, changed *bool) {
	if stmt == nil {
		return
	}

	for _, target := range stmt.TargetList {
		t.walkAndTransform(target, changed)
	}
	for _, from := range stmt.FromClause {
		t.walkAndTransform(from, changed)
	}
	t.walkAndTransform(stmt.WhereClause, changed)
	for _, group := range stmt.GroupClause {
		t.walkAndTransform(group, changed)
	}
	t.walkAndTransform(stmt.HavingClause, changed)
	for _, sort := range stmt.SortClause {
		t.walkAndTransform(sort, changed)
	}
	t.walkAndTransform(stmt.LimitCount, changed)
	t.walkAndTransform(stmt.LimitOffset, changed)

	// VALUES (...) rows — e.g. INSERT INTO t VALUES ('{1,2}'::int[]) — so casts
	// in a VALUES list (including PG array literals) are transformed.
	for _, valuesList := range stmt.ValuesLists {
		t.walkAndTransform(valuesList, changed)
	}

	if stmt.WithClause != nil {
		t.walkAndTransform(&pg_query.Node{Node: &pg_query.Node_WithClause{WithClause: stmt.WithClause}}, changed)
	}

	if stmt.Larg != nil {
		t.walkSelectStmt(stmt.Larg, changed)
	}
	if stmt.Rarg != nil {
		t.walkSelectStmt(stmt.Rarg, changed)
	}
}

// createRegclassFromNameSubquery creates a SubLink for 'tablename'::regclass or 'tablename'::text::regclass
// This converts: 'users'::regclass or 'users'::text::regclass
// To: (SELECT oid FROM pg_class_full WHERE relname = 'users') or (SELECT oid FROM pg_class_full WHERE relname = 'users'::text)
// In DuckLake mode, pg_class_full sources from DuckLake metadata for consistent PostgreSQL OIDs.
func (t *TypeCastTransform) createRegclassFromNameSubquery(arg *pg_query.Node) *pg_query.SubLink {
	if arg == nil {
		return nil
	}

	// Check for string literal or TypeCast to text-like type
	var whereExpr *pg_query.Node

	if aConst := arg.GetAConst(); aConst != nil {
		// Direct string literal: 'tablename'::regclass
		if sval := aConst.GetSval(); sval != nil && sval.Sval != "" {
			whereExpr = &pg_query.Node{
				Node: &pg_query.Node_AConst{
					AConst: &pg_query.A_Const{
						Val: &pg_query.A_Const_Sval{
							Sval: &pg_query.String{Sval: sval.Sval},
						},
					},
				},
			}
		}
	} else if typeCast := arg.GetTypeCast(); typeCast != nil {
		// TypeCast to text-like type: 'tablename'::text::regclass or col::text::regclass
		innerTypeName := extractTypeNameFromTypeName(typeCast.TypeName)
		if isTextType(innerTypeName) {
			// Use the entire TypeCast expression as the WHERE clause value
			whereExpr = arg
		}
	}

	if whereExpr == nil {
		return nil
	}

	// Build: SELECT oid FROM pg_class WHERE relname = <expr>
	// Create the SELECT target: oid
	targetList := []*pg_query.Node{
		{
			Node: &pg_query.Node_ResTarget{
				ResTarget: &pg_query.ResTarget{
					Val: &pg_query.Node{
						Node: &pg_query.Node_ColumnRef{
							ColumnRef: &pg_query.ColumnRef{
								Fields: []*pg_query.Node{
									{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: "oid"}}},
								},
							},
						},
					},
				},
			},
		},
	}

	// Create the FROM clause: memory.main.pg_class_full
	// We reference pg_class_full directly since TypeCastTransform runs after PgCatalogTransform.
	// In DuckLake mode, pg_class_full sources from DuckLake metadata for consistent PostgreSQL OIDs.
	fromClause := []*pg_query.Node{
		{
			Node: &pg_query.Node_RangeVar{
				RangeVar: &pg_query.RangeVar{
					Catalogname:    "memory",
					Schemaname:     "main",
					Relname:        "pg_class_full",
					Inh:            true,
					Relpersistence: "p",
				},
			},
		},
	}

	// Create the WHERE clause: relname = <expr>
	whereClause := &pg_query.Node{
		Node: &pg_query.Node_AExpr{
			AExpr: &pg_query.A_Expr{
				Kind: pg_query.A_Expr_Kind_AEXPR_OP,
				Name: []*pg_query.Node{
					{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: "="}}},
				},
				Lexpr: &pg_query.Node{
					Node: &pg_query.Node_ColumnRef{
						ColumnRef: &pg_query.ColumnRef{
							Fields: []*pg_query.Node{
								{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: "relname"}}},
							},
						},
					},
				},
				Rexpr: whereExpr,
			},
		},
	}

	// Build the SelectStmt
	// Note: If multiple tables with the same name exist in different schemas,
	// the subquery may return multiple rows and fail. This matches PostgreSQL's
	// behavior where ::regclass uses search_path to resolve ambiguity.
	selectStmt := &pg_query.SelectStmt{
		TargetList:  targetList,
		FromClause:  fromClause,
		WhereClause: whereClause,
	}

	// Create the SubLink (scalar subquery)
	return &pg_query.SubLink{
		SubLinkType: pg_query.SubLinkType_EXPR_SUBLINK,
		Subselect: &pg_query.Node{
			Node: &pg_query.Node_SelectStmt{
				SelectStmt: selectStmt,
			},
		},
	}
}

// createRegclassFromOidSubquery creates a SubLink for oid::regclass
// This converts: 12345::regclass
// To: (SELECT relname FROM pg_class_full WHERE oid = 12345)
// This is used when regclass is then cast to text (::regclass::text pattern)
func (t *TypeCastTransform) createRegclassFromOidSubquery(arg *pg_query.Node) *pg_query.SubLink {
	if arg == nil {
		return nil
	}

	// Check if argument is an integer constant or an explicit OID type cast
	var isOidLike bool
	var argCopy *pg_query.Node

	if aConst := arg.GetAConst(); aConst != nil {
		if aConst.GetIval() != nil {
			isOidLike = true
			argCopy = arg
		}
	} else if typeCast := arg.GetTypeCast(); typeCast != nil {
		// Nested type cast - check the inner cast's target type
		innerTypeName := extractTypeNameFromTypeName(typeCast.TypeName)
		if isOIDType(innerTypeName) {
			// Inner cast is to OID-like type (oid, int4, int8) -> use OID lookup
			isOidLike = true
			argCopy = arg
		}
		// For text-like types, return nil to let caller try name-based path
		// For unknown types, fall through to isOidLike = false (safe fallback)
	}
	// NOTE: ColumnRef is intentionally not handled here.
	// Without type information, we cannot reliably determine if a column contains
	// an OID or a name. Users who need OID lookup from columns should use explicit
	// cast: col::oid::regclass

	if !isOidLike {
		return nil
	}

	// Build: SELECT relname FROM pg_class_full WHERE oid = arg
	// Create the SELECT target: relname
	targetList := []*pg_query.Node{
		{
			Node: &pg_query.Node_ResTarget{
				ResTarget: &pg_query.ResTarget{
					Val: &pg_query.Node{
						Node: &pg_query.Node_ColumnRef{
							ColumnRef: &pg_query.ColumnRef{
								Fields: []*pg_query.Node{
									{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: "relname"}}},
								},
							},
						},
					},
				},
			},
		},
	}

	// Create the FROM clause: memory.main.pg_class_full
	fromClause := []*pg_query.Node{
		{
			Node: &pg_query.Node_RangeVar{
				RangeVar: &pg_query.RangeVar{
					Catalogname:    "memory",
					Schemaname:     "main",
					Relname:        "pg_class_full",
					Inh:            true,
					Relpersistence: "p",
				},
			},
		},
	}

	// Create the WHERE clause: oid = arg
	whereClause := &pg_query.Node{
		Node: &pg_query.Node_AExpr{
			AExpr: &pg_query.A_Expr{
				Kind: pg_query.A_Expr_Kind_AEXPR_OP,
				Name: []*pg_query.Node{
					{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: "="}}},
				},
				Lexpr: &pg_query.Node{
					Node: &pg_query.Node_ColumnRef{
						ColumnRef: &pg_query.ColumnRef{
							Fields: []*pg_query.Node{
								{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: "oid"}}},
							},
						},
					},
				},
				Rexpr: argCopy,
			},
		},
	}

	selectStmt := &pg_query.SelectStmt{
		TargetList:  targetList,
		FromClause:  fromClause,
		WhereClause: whereClause,
	}

	return &pg_query.SubLink{
		SubLinkType: pg_query.SubLinkType_EXPR_SUBLINK,
		Subselect: &pg_query.Node{
			Node: &pg_query.Node_SelectStmt{
				SelectStmt: selectStmt,
			},
		},
	}
}

// extractTypeNameFromTypeName extracts the lowercase type name from a TypeName node.
func extractTypeNameFromTypeName(typeName *pg_query.TypeName) string {
	if typeName == nil || len(typeName.Names) == 0 {
		return ""
	}

	// For pg_catalog.typename pattern, get the second name
	if len(typeName.Names) >= 2 {
		if first := typeName.Names[0]; first != nil {
			if str := first.GetString_(); str != nil && strings.EqualFold(str.Sval, "pg_catalog") {
				if second := typeName.Names[1]; second != nil {
					if typeStr := second.GetString_(); typeStr != nil {
						return strings.ToLower(typeStr.Sval)
					}
				}
			}
		}
		// For other schema.typename patterns, get the last name
		last := typeName.Names[len(typeName.Names)-1]
		if str := last.GetString_(); str != nil {
			return strings.ToLower(str.Sval)
		}
	}

	// Single name
	if first := typeName.Names[0]; first != nil {
		if str := first.GetString_(); str != nil {
			return strings.ToLower(str.Sval)
		}
	}
	return ""
}

// isOIDType returns true if the type name represents an OID-like type.
func isOIDType(typeName string) bool {
	switch typeName {
	case "oid", "int4", "int8", "integer", "bigint":
		return true
	}
	return false
}

// isTextType returns true if the type name represents a text-like type.
func isTextType(typeName string) bool {
	switch typeName {
	case "text", "varchar", "name", "char", "bpchar", "character varying":
		return true
	}
	return false
}

// pgArrayLiteralToArrayExpr converts a literal Postgres array text form (e.g.
// '{1,2,3}', '{a,b}', '{1,NULL,3}', '{"a,b",c}') into a DuckDB ARRAY[...]
// expression node. Each element becomes a single-quoted string A_Const (or a
// NULL const for the bare NULL token); the surrounding ::TARGET[] cast then
// applies the element type. Returns nil (leave untransformed) for non-literal
// args or nested/multi-dimensional literals.
func pgArrayLiteralToArrayExpr(arg *pg_query.Node) *pg_query.Node {
	if arg == nil {
		return nil
	}
	ac := arg.GetAConst()
	if ac == nil {
		return nil
	}
	sval := ac.GetSval()
	if sval == nil {
		return nil
	}
	elems, ok := parsePGArrayLiteral(sval.Sval)
	if !ok {
		return nil
	}
	nodes := make([]*pg_query.Node, 0, len(elems))
	for _, e := range elems {
		if e.isNull {
			nodes = append(nodes, &pg_query.Node{
				Node: &pg_query.Node_AConst{AConst: &pg_query.A_Const{Isnull: true}},
			})
			continue
		}
		nodes = append(nodes, stringConstNode(e.val))
	}
	return &pg_query.Node{
		Node: &pg_query.Node_AArrayExpr{
			AArrayExpr: &pg_query.A_ArrayExpr{Elements: nodes},
		},
	}
}

type pgArrayElem struct {
	val    string
	isNull bool
}

// parsePGArrayLiteral parses a one-dimensional Postgres array literal '{...}'.
// It handles unquoted elements, double-quoted elements (with \" and \\ escapes
// and embedded commas), and the bare unquoted NULL token. It returns ok=false
// for input that is not a brace-wrapped literal or that contains a nested '{'
// (multi-dimensional arrays are left untransformed).
func parsePGArrayLiteral(s string) ([]pgArrayElem, bool) {
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return nil, false
	}
	inner := s[1 : len(s)-1]
	if strings.Contains(inner, "{") {
		return nil, false // multi-dimensional: out of scope
	}
	var elems []pgArrayElem
	if strings.TrimSpace(inner) == "" {
		return elems, true // empty array
	}
	i, n := 0, len(inner)
	for i < n {
		for i < n && (inner[i] == ' ' || inner[i] == '\t') {
			i++
		}
		if i < n && inner[i] == '"' {
			i++
			var b strings.Builder
			for i < n {
				c := inner[i]
				if c == '\\' && i+1 < n {
					b.WriteByte(inner[i+1])
					i += 2
					continue
				}
				if c == '"' {
					i++
					break
				}
				b.WriteByte(c)
				i++
			}
			elems = append(elems, pgArrayElem{val: b.String()})
			for i < n && inner[i] != ',' {
				i++
			}
			if i < n {
				i++
			}
			continue
		}
		start := i
		for i < n && inner[i] != ',' {
			// PG also honors backslash escapes in unquoted elements ('{a\,b}' is one
			// element "a,b"). We don't implement that; bail so the literal reaches
			// DuckDB untouched (hard error) instead of silently mis-splitting.
			if inner[i] == '\\' {
				return nil, false
			}
			i++
		}
		tok := strings.TrimSpace(inner[start:i])
		if i < n {
			i++
		}
		if strings.EqualFold(tok, "NULL") {
			elems = append(elems, pgArrayElem{isNull: true})
		} else {
			elems = append(elems, pgArrayElem{val: tok})
		}
	}
	return elems, true
}
