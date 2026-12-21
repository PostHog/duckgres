package transform

import (
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
)

// PgCatalogTransform removes pg_catalog schema prefixes and redirects
// table references to our compatibility views.
type PgCatalogTransform struct {
	// ViewMappings maps pg_catalog table names to our compatibility views
	ViewMappings map[string]string

	// Functions that need pg_catalog prefix stripped
	Functions map[string]bool

	// CustomMacros are our custom macros that need memory.main. prefix in DuckLake mode
	// because they're created in the memory database
	CustomMacros map[string]bool

	// DuckLakeMode indicates whether we're running with DuckLake attached
	DuckLakeMode bool
}

// NewPgCatalogTransform creates a new PgCatalogTransform with default mappings.
func NewPgCatalogTransform() *PgCatalogTransform {
	return NewPgCatalogTransformWithConfig(false)
}

// NewPgCatalogTransformWithConfig creates a new PgCatalogTransform with configuration.
func NewPgCatalogTransformWithConfig(duckLakeMode bool) *PgCatalogTransform {
	return &PgCatalogTransform{
		DuckLakeMode: duckLakeMode,
		ViewMappings: map[string]string{
			"pg_class":                "pg_class_full",
			"pg_database":             "pg_database",
			"pg_namespace":            "pg_namespace",
			"pg_tables":               "pg_tables",
			"pg_views":                "pg_views",
			"pg_sequences":            "pg_sequences",
			"pg_collation":            "pg_collation",
			"pg_policy":               "pg_policy",
			"pg_roles":                "pg_roles",
			"pg_statistic_ext":        "pg_statistic_ext",
			"pg_publication_tables":   "pg_publication_tables",
			"pg_rules":                "pg_rules",
			"pg_publication":          "pg_publication",
			"pg_publication_rel":      "pg_publication_rel",
			"pg_inherits":             "pg_inherits",
			"pg_matviews":             "pg_matviews",
			"pg_stat_user_tables":     "pg_stat_user_tables",
			"pg_statio_user_tables":   "pg_statio_user_tables",
			"pg_stat_statements":      "pg_stat_statements",
			"pg_partitioned_table":    "pg_partitioned_table",
			"pg_type":                 "pg_type",
			"pg_attribute":            "pg_attribute",
			"pg_index":                "pg_index",
			"pg_constraint":           "pg_constraint",
			"pg_enum":                 "pg_enum",
			"pg_indexes":              "pg_indexes",
			"pg_stat_activity":        "pg_stat_activity",
			"pg_shdescription":        "pg_shdescription",
			"pg_auth_members":         "pg_auth_members",
			"pg_opclass":              "pg_opclass",
			"pg_conversion":           "pg_conversion",
			"pg_language":             "pg_language",
			"pg_extension":            "pg_extension",
			"pg_foreign_server":       "pg_foreign_server",
			"pg_foreign_data_wrapper": "pg_foreign_data_wrapper",
			"pg_foreign_table":        "pg_foreign_table",
			"pg_trigger":              "pg_trigger",
			"pg_locks":                "pg_locks",
			"pg_rewrite":              "pg_rewrite",
			// Stub relations created by initPgCatalog for tool/driver introspection
			// (server/catalog.go); identity mappings so DuckLake mode resolves them.
			"pg_user":                 "pg_user",
			"pg_shadow":               "pg_shadow",
			"pg_authid":               "pg_authid",
			"pg_cast":                 "pg_cast",
			"pg_operator":             "pg_operator",
			"pg_aggregate":            "pg_aggregate",
			"pg_event_trigger":        "pg_event_trigger",
			"pg_available_extensions": "pg_available_extensions",
			"pg_timezone_names":       "pg_timezone_names",
			"pg_stat_database":        "pg_stat_database",
			"pg_stat_all_tables":      "pg_stat_all_tables",
			"pg_replication_slots":    "pg_replication_slots",
			"pg_db_role_setting":      "pg_db_role_setting",
			"pg_default_acl":          "pg_default_acl",
			"pg_range":                "pg_range",
			"pg_largeobject":          "pg_largeobject",
			"pg_cursors":              "pg_cursors",
		},
		Functions: map[string]bool{
			"pg_get_userbyid":                 true,
			"pg_table_is_visible":             true,
			"pg_get_expr":                     true,
			"pg_encoding_to_char":             true,
			"format_type":                     true,
			"obj_description":                 true,
			"col_description":                 true,
			"shobj_description":               true,
			"pg_get_viewdef":                  true,
			"pg_get_indexdef":                 true,
			"pg_get_constraintdef":            true,
			"pg_get_partkeydef":               true,
			"pg_get_statisticsobjdef_columns": true,
			"pg_get_serial_sequence":          true,
			"pg_relation_is_publishable":      true,
			"current_setting":                 true,
			"pg_is_in_recovery":               true,
			"has_schema_privilege":            true,
			"has_table_privilege":             true,
			"has_any_column_privilege":        true,
			"has_database_privilege":          true,
			"array_to_string":                 true,
			"version":                         true,
			"similar_to_escape":               true, // Convert SIMILAR TO patterns to regex
			"unnest":                          true, // DuckDB has unnest, just strip pg_catalog prefix
			"json_object":                     true, // DuckDB native function, just strip pg_catalog prefix
			"uptime":                          true, // Server uptime as INTERVAL
			"worker_uptime":                   true, // Current process uptime as INTERVAL
			"control_plane_version":           true, // Server/control-plane version
			"worker_version":                  true, // Worker process version
			"div":                             true, // Integer division macro
			"array_remove":                    true, // Remove element from array macro
			"array_lower":                     true, // PostgreSQL array lower-bound compatibility macro
			"to_number":                       true, // Parse formatted number string macro
			"pg_backend_pid":                  true, // Backend process ID macro
			"pg_total_relation_size":          true, // Total table size stub
			"pg_stat_get_numscans":            true, // Index/table scan count stub
			"pg_relation_size":                true, // Table size stub
			"pg_table_size":                   true, // Table size excl. indexes stub
			"pg_indexes_size":                 true, // Index size stub
			"pg_database_size":                true, // Database size stub
			"pg_size_pretty":                  true, // Format bytes as human-readable
			"txid_current":                    true, // Transaction ID stub
			"pg_current_xact_id":              true, // Transaction ID PG13+ stub
			"quote_ident":                     true, // Quote identifier
			"quote_literal":                   true, // Quote literal
			"quote_nullable":                  true, // Quote nullable value
			// PostgreSQL builtin-compat macros
			"set_config":                         true, // Session-setting writer (value-returning)
			"uuid_generate_v4":                   true, // uuid-ossp v4 alias
			"statement_timestamp":                true, // now() alias
			"timeofday":                          true, // PG-shaped wall-clock text
			"pg_get_function_arguments":          true, // \df signature stub
			"pg_get_function_result":             true, // \df result-type stub
			"pg_get_function_identity_arguments": true, // identity-arg stub
			"pg_get_triggerdef":                  true, // Trigger DDL stub (NULL)
			"pg_jit_available":                   true, // JIT stub (false)
			"row_security_active":                true, // RLS stub (false)
			"pg_collation_for":                   true, // Collation stub
			"pg_input_is_valid":                  true, // Bounded input validator
			"to_regclass":                        true, // Name->oid probe
			"to_regtype":                         true, // Type-name->oid probe
			"to_regproc":                         true, // Function-name->oid probe
			"jsonb_pretty":                       true, // Indented JSON
			"json_typeof":                        true, // PG-vocabulary JSON type name
			"jsonb_typeof":                       true, // PG-vocabulary JSON type name
			"duckgres_string_to_array3":          true, // 3-arg string_to_array (nullstr)
			"to_ascii":                           true, // Accent-stripping transliteration
			"convert_from":                       true, // bytea->text (UTF8)
			"width_bucket":                       true, // Equi-width histogram bucketing
			"scale":                              true, // Numeric scale
			"min_scale":                          true, // Numeric min scale
			"masklen":                            true, // inet prefix length
			"hostmask":                           true, // inet host mask
			"set_masklen":                        true, // inet set prefix length
			"inet_same_family":                   true, // inet family compare
			"array_positions":                    true, // indices of all matching elements
			"array_replace":                      true, // replace all matching elements
			"array_fill":                         true, // 1-D fill
			"trim_array":                         true, // drop last n elements
			"array_dims":                         true, // 1-D bounds string
			"date_bin":                           true, // bin timestamp to stride
			"make_interval":                      true, // interval from components
			"justify_hours":                      true, // roll 24h into days
			"justify_days":                       true, // roll 30d into months
			"justify_interval":                   true, // roll hours and days
			"decode":                             true, // bytea decode (base64/hex/escape) macro
			"encode":                             true, // bytea encode (base64/hex/escape) macro
			"inet_server_addr":                   true, // INET-typed NULL stub
			"json_array_elements":                true, // SRF: array elements (json)
			"jsonb_array_elements":               true, // SRF: array elements (jsonb)
			"json_array_elements_text":           true, // SRF: array elements (text)
			"jsonb_each":                         true, // SRF: object key/value (json)
			"json_each_text":                     true, // SRF: object key/value (text)
			"pg_options_to_table":                true, // SRF: reloptions split
			"aclexplode":                         true, // SRF: ACL explode (empty)
			"pg_get_keywords":                    true, // SRF: keyword catalog
			"pg_identify_object":                 true, // object address -> identity row
		},
		// Our custom macros that are created in memory.main and need explicit qualification
		// in DuckLake mode. These are NOT built-in DuckDB pg_catalog functions.
		// IMPORTANT: Keep in sync with macros defined in server/catalog.go initPgCatalog()
		CustomMacros: map[string]bool{
			"pg_get_userbyid":                 true,
			"pg_table_is_visible":             true, // search-path visibility stub (catalog.go initPgCatalog)
			"array_to_string":                 true, // dual-arity macro (3-arg nullstr form) in catalog.go
			"pg_encoding_to_char":             true,
			"pg_is_in_recovery":               true,
			"pg_relation_is_publishable":      true,
			"pg_get_statisticsobjdef_columns": true,
			"pg_get_serial_sequence":          true, // Returns NULL - DuckDB doesn't support identity columns
			"shobj_description":               true,
			"current_setting":                 true, // Override DuckDB's built-in with our PostgreSQL-compatible version
			"version":                         true, // PostgreSQL-compatible version string for SQLAlchemy
			"format_type":                     true, // Custom format_type with full PostgreSQL typemod support
			"has_schema_privilege":            true, // Schema access check
			"has_table_privilege":             true, // Table access check
			"has_any_column_privilege":        true, // Column access check
			"has_database_privilege":          true, // Database access check
			"similar_to_escape":               true, // Convert SIMILAR TO patterns to regex
			"pg_get_indexdef":                 true, // Returns empty string (no DuckDB built-in)
			"obj_description":                 true, // Returns NULL
			"col_description":                 true, // Returns NULL
			"pg_get_partkeydef":               true, // Returns empty string
			"uptime":                          true, // Server uptime as INTERVAL
			"worker_uptime":                   true, // Current process uptime as INTERVAL
			"control_plane_version":           true, // Server/control-plane version
			"worker_version":                  true, // Worker process version
			"div":                             true, // Integer division
			"array_remove":                    true, // Remove element from array
			"array_lower":                     true, // PostgreSQL array lower-bound compatibility
			"to_number":                       true, // Parse formatted number string
			"pg_backend_pid":                  true, // Backend process ID
			"pg_stat_get_numscans":            true, // Index/table scan count
			"pg_total_relation_size":          true, // Total table size
			"pg_relation_size":                true, // Table size
			"pg_table_size":                   true, // Table size excl. indexes
			"pg_indexes_size":                 true, // Index size
			"pg_database_size":                true, // Database size
			"pg_size_pretty":                  true, // Format bytes as human-readable
			"txid_current":                    true, // Transaction ID
			"pg_current_xact_id":              true, // Transaction ID PG13+
			"quote_ident":                     true, // Quote identifier
			"quote_literal":                   true, // Quote literal
			"quote_nullable":                  true, // Quote nullable value
			// PostgreSQL builtin-compat macros
			"set_config":                         true, // Session-setting writer (value-returning)
			"uuid_generate_v4":                   true, // uuid-ossp v4 alias
			"statement_timestamp":                true, // now() alias
			"timeofday":                          true, // PG-shaped wall-clock text
			"pg_get_function_arguments":          true, // \df signature stub
			"pg_get_function_result":             true, // \df result-type stub
			"pg_get_function_identity_arguments": true, // identity-arg stub
			"pg_get_triggerdef":                  true, // Trigger DDL stub (NULL)
			"pg_jit_available":                   true, // JIT stub (false)
			"row_security_active":                true, // RLS stub (false)
			"pg_collation_for":                   true, // Collation stub
			"pg_input_is_valid":                  true, // Bounded input validator
			"to_regclass":                        true, // Name->oid probe
			"to_regtype":                         true, // Type-name->oid probe
			"to_regproc":                         true, // Function-name->oid probe
			"jsonb_pretty":                       true, // Indented JSON
			"json_typeof":                        true, // PG-vocabulary JSON type name
			"jsonb_typeof":                       true, // PG-vocabulary JSON type name
			"duckgres_string_to_array3":          true, // 3-arg string_to_array (nullstr)
			"to_ascii":                           true, // Accent-stripping transliteration
			"convert_from":                       true, // bytea->text (UTF8)
			"width_bucket":                       true, // Equi-width histogram bucketing
			"scale":                              true, // Numeric scale
			"min_scale":                          true, // Numeric min scale
			"masklen":                            true, // inet prefix length
			"hostmask":                           true, // inet host mask
			"set_masklen":                        true, // inet set prefix length
			"inet_same_family":                   true, // inet family compare
			"array_positions":                    true, // indices of all matching elements
			"array_replace":                      true, // replace all matching elements
			"array_fill":                         true, // 1-D fill
			"trim_array":                         true, // drop last n elements
			"array_dims":                         true, // 1-D bounds string
			"date_bin":                           true, // bin timestamp to stride
			"make_interval":                      true, // interval from components
			"justify_hours":                      true, // roll 24h into days
			"justify_days":                       true, // roll 30d into months
			"justify_interval":                   true, // roll hours and days
			"decode":                             true, // bytea decode (base64/hex/escape) macro
			"encode":                             true, // bytea encode (base64/hex/escape) macro
			"inet_server_addr":                   true, // INET-typed NULL stub
			"json_array_elements":                true, // SRF: array elements (json)
			"jsonb_array_elements":               true, // SRF: array elements (jsonb)
			"json_array_elements_text":           true, // SRF: array elements (text)
			"jsonb_each":                         true, // SRF: object key/value (json)
			"json_each_text":                     true, // SRF: object key/value (text)
			"pg_options_to_table":                true, // SRF: reloptions split
			"aclexplode":                         true, // SRF: ACL explode (empty)
			"pg_get_keywords":                    true, // SRF: keyword catalog
			"pg_identify_object":                 true, // object address -> identity row

			// ClickHouse SQL macros (server/chsql.go initClickHouseMacros)
			"tostring":          true,
			"toint32":           true,
			"toint64":           true,
			"tofloat":           true,
			"toint32ornull":     true,
			"toint32orzero":     true,
			"intdiv":            true,
			"modulo":            true,
			"empty":             true,
			"notempty":          true,
			"splitbychar":       true,
			"lengthutf8":        true,
			"toyear":            true,
			"tomonth":           true,
			"todayofmonth":      true,
			"toyyyymmdd":        true,
			"toyyyymm":          true,
			"protocol":          true,
			"domain":            true,
			"topleveldomain":    true,
			"ipv4numtostring":   true,
			"jsonextractstring": true,
			"jsonhas":           true,
			"generateuuidv4":    true,
			"ifnull":            true,
		},
	}
}

func (t *PgCatalogTransform) Name() string {
	return "pgcatalog"
}

func (t *PgCatalogTransform) Transform(tree *pg_query.ParseResult, result *Result) (bool, error) {
	changed := false

	for _, stmt := range tree.Stmts {
		if stmt.Stmt == nil {
			continue
		}

		// Walk the entire statement looking for nodes to transform
		t.walkAndTransform(stmt.Stmt, &changed)
	}

	return changed, nil
}

func (t *PgCatalogTransform) walkAndTransform(node *pg_query.Node, changed *bool) {
	if node == nil {
		return
	}

	switch n := node.Node.(type) {
	case *pg_query.Node_RangeVar:
		// Table references: pg_catalog.pg_class -> pg_class_full
		// In DuckLake mode, we need to fully qualify with memory.main
		if n.RangeVar != nil {
			relname := strings.ToLower(n.RangeVar.Relname)

			if strings.EqualFold(n.RangeVar.Schemaname, "pg_catalog") {
				// Handle pg_catalog prefixed references (with or without catalog qualifier)
				// e.g., pg_catalog.pg_class, memory.pg_catalog.pg_class, ducklake.pg_catalog.pg_class
				if newName, ok := t.ViewMappings[relname]; ok {
					n.RangeVar.Relname = newName
					// Views are in memory.main schema - always use explicit catalog
					// This ensures views work regardless of default catalog (DuckLake or not)
					n.RangeVar.Catalogname = "memory"
					n.RangeVar.Schemaname = "main"
				} else {
					n.RangeVar.Catalogname = ""
					n.RangeVar.Schemaname = ""
				}
				*changed = true
			} else if n.RangeVar.Schemaname == "" && n.RangeVar.Catalogname == "" {
				// Handle unqualified pg_catalog view names
				// e.g., "SELECT * FROM pg_matviews" -> "SELECT * FROM memory.main.pg_matviews"
				// Always qualify to ensure views are found regardless of default catalog
				if newName, ok := t.ViewMappings[relname]; ok {
					n.RangeVar.Relname = newName
					n.RangeVar.Catalogname = "memory"
					n.RangeVar.Schemaname = "main"
					*changed = true
				}
			}
		}

	case *pg_query.Node_FuncCall:
		// Function calls: pg_catalog.format_type() -> format_type()
		// In DuckLake mode, our custom macros need memory.main. prefix
		if n.FuncCall != nil {
			funcName := ""

			// Get the function name (last element of funcname)
			if len(n.FuncCall.Funcname) >= 1 {
				lastIdx := len(n.FuncCall.Funcname) - 1
				if last := n.FuncCall.Funcname[lastIdx]; last != nil {
					if funcStr := last.GetString_(); funcStr != nil {
						funcName = strings.ToLower(funcStr.Sval)
					}
				}
			}

			if dropsUserArgFromPrivilegeCheck(funcName, len(n.FuncCall.Args)) {
				n.FuncCall.Args = n.FuncCall.Args[1:]
				*changed = true
			}

			// pg_get_viewdef(oid, pretty) → pg_get_viewdef(oid)
			// DuckDB only has the 1-arg form. The pretty arg controls whitespace
			// formatting in PostgreSQL — purely cosmetic, no client depends on it.
			// We drop it so DuckDB's built-in returns the actual view definition.
			if funcName == "pg_get_viewdef" && len(n.FuncCall.Args) == 2 {
				n.FuncCall.Args = n.FuncCall.Args[:1]
				*changed = true
			}

			// pg_get_expr(expr, relid, pretty) → pg_get_expr(expr, relid)
			// DuckDB has a 2-arg built-in that returns the expression text.
			// The pretty arg is cosmetic (same as pg_get_viewdef). We drop it
			// so DuckDB's built-in works instead of our NULL-returning stub.
			if funcName == "pg_get_expr" && len(n.FuncCall.Args) == 3 {
				n.FuncCall.Args = n.FuncCall.Args[:2]
				*changed = true
			}

			// pg_get_constraintdef(oid, pretty) → pg_get_constraintdef(oid)
			// Same pattern — DuckDB has a 1-arg built-in, pretty is cosmetic.
			if funcName == "pg_get_constraintdef" && len(n.FuncCall.Args) == 2 {
				n.FuncCall.Args = n.FuncCall.Args[:1]
				*changed = true
			}

			// Handle pg_catalog prefixed functions
			if len(n.FuncCall.Funcname) >= 2 {
				if first := n.FuncCall.Funcname[0]; first != nil {
					if str := first.GetString_(); str != nil && strings.EqualFold(str.Sval, "pg_catalog") {
						if t.Functions[funcName] {
							// Check if this is a custom macro that needs memory.main. prefix
							if t.DuckLakeMode && t.CustomMacros[funcName] {
								// Replace pg_catalog with memory.main
								n.FuncCall.Funcname[0] = &pg_query.Node{
									Node: &pg_query.Node_String_{
										String_: &pg_query.String{Sval: "memory"},
									},
								}
								// Insert main between memory and funcname
								n.FuncCall.Funcname = append(n.FuncCall.Funcname[:1],
									append([]*pg_query.Node{{
										Node: &pg_query.Node_String_{
											String_: &pg_query.String{Sval: "main"},
										},
									}}, n.FuncCall.Funcname[1:]...)...)
							} else {
								// Remove the pg_catalog prefix
								n.FuncCall.Funcname = n.FuncCall.Funcname[1:]
							}
							*changed = true
						}
					}
				}
			} else if len(n.FuncCall.Funcname) == 1 && t.DuckLakeMode && t.CustomMacros[funcName] {
				// Unqualified call to a custom macro in DuckLake mode
				// Add memory.main. prefix
				n.FuncCall.Funcname = []*pg_query.Node{
					{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: "memory"}}},
					{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: "main"}}},
					n.FuncCall.Funcname[0],
				}
				*changed = true
			}
		}
		// Recurse into function arguments
		if n.FuncCall != nil {
			for _, arg := range n.FuncCall.Args {
				t.walkAndTransform(arg, changed)
			}
		}

	case *pg_query.Node_TypeCast:
		// Recurse into type cast arguments
		if n.TypeCast != nil {
			t.walkAndTransform(n.TypeCast.Arg, changed)
		}

	case *pg_query.Node_ColumnRef:
		// Rewrite qualified column references to match renamed tables
		if n.ColumnRef != nil && len(n.ColumnRef.Fields) >= 2 {
			if first := n.ColumnRef.Fields[0]; first != nil {
				if str := first.GetString_(); str != nil {
					tableName := strings.ToLower(str.Sval)
					if newName, ok := t.ViewMappings[tableName]; ok {
						str.Sval = newName
						*changed = true
					}
				}
			}
		}

	case *pg_query.Node_AExpr:
		// Expression: check for OPERATOR(pg_catalog.~) pattern
		if n.AExpr != nil {
			// Handle the special OPERATOR(pg_catalog.xxx) syntax
			// This appears as an A_Expr with name containing pg_catalog
			if len(n.AExpr.Name) >= 2 {
				if first := n.AExpr.Name[0]; first != nil {
					if str := first.GetString_(); str != nil && strings.EqualFold(str.Sval, "pg_catalog") {
						// Remove pg_catalog from operator name
						n.AExpr.Name = n.AExpr.Name[1:]
						*changed = true
					}
				}
			}
			t.walkAndTransform(n.AExpr.Lexpr, changed)
			t.walkAndTransform(n.AExpr.Rexpr, changed)
		}

	case *pg_query.Node_SelectStmt:
		if n.SelectStmt != nil {
			t.walkSelectStmt(n.SelectStmt, changed)
		}

	case *pg_query.Node_InsertStmt:
		if n.InsertStmt != nil {
			if n.InsertStmt.Relation != nil {
				t.walkAndTransform(&pg_query.Node{Node: &pg_query.Node_RangeVar{RangeVar: n.InsertStmt.Relation}}, changed)
			}
			for _, col := range n.InsertStmt.Cols {
				t.walkAndTransform(col, changed)
			}
			t.walkAndTransform(n.InsertStmt.SelectStmt, changed)
		}

	case *pg_query.Node_UpdateStmt:
		if n.UpdateStmt != nil {
			if n.UpdateStmt.Relation != nil {
				t.walkAndTransform(&pg_query.Node{Node: &pg_query.Node_RangeVar{RangeVar: n.UpdateStmt.Relation}}, changed)
			}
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
			if n.DeleteStmt.Relation != nil {
				t.walkAndTransform(&pg_query.Node{Node: &pg_query.Node_RangeVar{RangeVar: n.DeleteStmt.Relation}}, changed)
			}
			t.walkAndTransform(n.DeleteStmt.WhereClause, changed)
		}

	case *pg_query.Node_JoinExpr:
		if n.JoinExpr != nil {
			t.walkAndTransform(n.JoinExpr.Larg, changed)
			t.walkAndTransform(n.JoinExpr.Rarg, changed)
			t.walkAndTransform(n.JoinExpr.Quals, changed)
		}

	case *pg_query.Node_SubLink:
		if n.SubLink != nil {
			t.walkAndTransform(n.SubLink.Subselect, changed)
			t.walkAndTransform(n.SubLink.Testexpr, changed)
		}

	case *pg_query.Node_RangeFunction:
		// Function in FROM clause like: FROM unnest(...)
		if n.RangeFunction != nil {
			for _, funcList := range n.RangeFunction.Functions {
				// Each function is wrapped in a List
				if list := funcList.GetList(); list != nil {
					for _, item := range list.Items {
						t.walkAndTransform(item, changed)
					}
				}
			}
		}

	case *pg_query.Node_BoolExpr:
		if n.BoolExpr != nil {
			for _, arg := range n.BoolExpr.Args {
				t.walkAndTransform(arg, changed)
			}
		}

	case *pg_query.Node_ResTarget:
		if n.ResTarget != nil {
			t.walkAndTransform(n.ResTarget.Val, changed)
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

	case *pg_query.Node_List:
		if n.List != nil {
			for _, item := range n.List.Items {
				t.walkAndTransform(item, changed)
			}
		}

	case *pg_query.Node_CollateClause:
		// COLLATE pg_catalog."default" -> remove the entire COLLATE clause
		if n.CollateClause != nil {
			// Check if it's pg_catalog.default collation
			if len(n.CollateClause.Collname) >= 2 {
				if first := n.CollateClause.Collname[0]; first != nil {
					if str := first.GetString_(); str != nil && strings.EqualFold(str.Sval, "pg_catalog") {
						if second := n.CollateClause.Collname[1]; second != nil {
							if collStr := second.GetString_(); collStr != nil && strings.EqualFold(collStr.Sval, "default") {
								// Replace the CollateClause node with its Arg
								// This removes "COLLATE pg_catalog.default" entirely
								if n.CollateClause.Arg != nil {
									node.Node = n.CollateClause.Arg.Node
									*changed = true
									// Continue walking from the replaced node
									t.walkAndTransform(node, changed)
									return
								}
							}
						}
					}
				}
			}
			t.walkAndTransform(n.CollateClause.Arg, changed)
		}

	case *pg_query.Node_SortBy:
		// ORDER BY clause items
		if n.SortBy != nil {
			t.walkAndTransform(n.SortBy.Node, changed)
		}

	case *pg_query.Node_ViewStmt:
		if n.ViewStmt != nil {
			if n.ViewStmt.View != nil {
				t.walkAndTransform(&pg_query.Node{Node: &pg_query.Node_RangeVar{RangeVar: n.ViewStmt.View}}, changed)
			}
			t.walkAndTransform(n.ViewStmt.Query, changed)
		}
	}
}

func dropsUserArgFromPrivilegeCheck(funcName string, argCount int) bool {
	if argCount != 3 {
		return false
	}

	switch funcName {
	case "has_schema_privilege", "has_table_privilege", "has_any_column_privilege", "has_database_privilege":
		return true
	default:
		return false
	}
}

func (t *PgCatalogTransform) walkSelectStmt(stmt *pg_query.SelectStmt, changed *bool) {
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

	if stmt.WithClause != nil {
		t.walkAndTransform(&pg_query.Node{Node: &pg_query.Node_WithClause{WithClause: stmt.WithClause}}, changed)
	}

	// Handle UNION/INTERSECT/EXCEPT
	if stmt.Larg != nil {
		t.walkSelectStmt(stmt.Larg, changed)
	}
	if stmt.Rarg != nil {
		t.walkSelectStmt(stmt.Rarg, changed)
	}
}
