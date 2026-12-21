package transform

import (
	"fmt"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
)

// FunctionTransform converts PostgreSQL function calls to DuckDB equivalents.
// Based on sqlglot's DuckDB dialect function mappings.
type FunctionTransform struct{}

func NewFunctionTransform() *FunctionTransform {
	return &FunctionTransform{}
}

func (t *FunctionTransform) Name() string {
	return "functions"
}

// Simple function name mappings (PostgreSQL -> DuckDB)
// These are direct renames where the semantics are identical or close enough
var functionNameMapping = map[string]string{
	// Array functions
	"array_length":  "len",
	"array_upper":   "len", // approximate - array_upper returns upper bound
	"array_cat":     "list_concat",
	"array_append":  "list_append",
	"array_prepend": "list_prepend",
	// array_position 2-arg maps to list_position; the 3-arg (start) form is
	// rewritten in functions_compat.go before this mapping is consulted.
	"array_position": "list_position",
	"unnest":         "unnest", // same name, but semantics differ slightly
	// PG cardinality counts elements (array-only). DuckDB's builtin cardinality
	// is MAP-only; len() gives the (outer-dimension) element count, which matches
	// PG for the common flat-array case.
	"cardinality": "len",

	// String functions
	"strpos": "strpos", // same
	// substr/substring are handled as special functions (PG window / regex
	// semantics differ from DuckDB) — see handleSpecialFunction.
	"btrim": "trim",
	"ltrim":        "ltrim", // same
	"rtrim":        "rtrim", // same
	"lpad":         "lpad",  // same
	"rpad":         "rpad",  // same
	"chr":          "chr",   // same
	"ascii":        "ascii", // same
	"repeat":       "repeat", // same
	"reverse":      "reverse", // same
	"split_part":   "split_part", // same
	// string_to_array is a special function (3-arg nullstr form needs a macro).
	"array_to_string": "array_to_string", // DuckDB has this

	// Math functions
	"cbrt":   "cbrt",  // same
	"mod":    "mod",   // same (also %)
	"trunc":  "trunc", // same
	"width_bucket": "width_bucket", // same

	// Date/time functions
	"date_part":   "date_part",   // same
	"date_trunc":  "date_trunc",  // same but different behavior
	"extract":     "extract",     // same
	"age":         "age",         // DuckDB has this
	"now":         "now",         // same (also current_timestamp)
	"current_date": "current_date",
	"current_time": "current_time",
	"current_timestamp": "current_timestamp",
	// localtime/localtimestamp/timeofday are intentionally NOT mapped here:
	// the first two parse as SQLValueFunction (never FuncCall — handled in
	// transformSQLValueFunction), and timeofday() resolves to a PG-shaped
	// text macro in server/catalog.go initPgCatalog.
	"clock_timestamp": "now", // wall-clock time (close enough)
	"make_date":   "make_date",   // same
	"make_time":   "make_time",   // same
	"make_timestamp": "make_timestamp", // same

	// Aggregate functions
	"string_agg":  "string_agg",  // same
	"array_agg":   "list",        // DuckDB uses list() for array aggregation
	"bool_and":    "bool_and",    // same
	"bool_or":     "bool_or",     // same
	"bit_and":     "bit_and",     // same
	"bit_or":      "bit_or",      // same
	"every":       "bool_and",    // EVERY is alias for BOOL_AND

	// JSON functions (PostgreSQL -> DuckDB)
	"json_build_object":  "json_object",
	"jsonb_build_object": "json_object",
	"json_build_array":   "json_array",
	"jsonb_build_array":  "json_array",
	"json_agg":           "json_group_array",
	"jsonb_agg":          "json_group_array",
	"json_object_agg":    "json_group_object",
	"jsonb_object_agg":   "json_group_object",
	"json_array_length":  "json_array_length",
	"jsonb_array_length": "json_array_length",
	// json_typeof/jsonb_typeof are intentionally NOT mapped to json_type:
	// they resolve to macros in server/catalog.go initPgCatalog that translate
	// DuckDB's type vocabulary (UBIGINT/VARCHAR/...) to PG's (number/string/...).
	// json_extract_path(_text) variants are special functions (variadic paths).
	"json_object_keys":  "json_keys",
	"jsonb_object_keys": "json_keys",

	// Type conversion
	"to_json":   "to_json",
	"to_jsonb":  "to_json",

	// Regex functions (regexp_match/regexp_matches are special functions —
	// a PG flags argument must be shifted past DuckDB's group-index slot)
	"regexp_replace": "regexp_replace", // same
	"regexp_split_to_array": "regexp_split_to_array",
	"regexp_split_to_table": "regexp_split_to_table",

	// Misc functions
	"generate_series": "generate_series", // DuckDB has this now
	"coalesce":        "coalesce",        // same
	"nullif":          "nullif",          // same
	"greatest":        "greatest",        // same
	"least":           "least",           // same
	"md5":             "md5",             // same
	"sha256":          "sha256",          // same (DuckDB extension)
	// NOTE: encode/decode are intentionally NOT mapped here. DuckDB's builtins have
	// incompatible 2-arg PostgreSQL semantics (silently-wrong / binder errors); they are
	// emulated by 2-arg shadowing macros in server/catalog.go initPgCatalog.
	"pg_typeof":       "typeof",          // DuckDB equivalent

	// Information functions (mostly stubs or approximations)
	"current_database": "current_database",
	"current_schema":   "current_schema",
	"current_schemas":  "current_schemas",
	"current_user":     "current_user",
	"session_user":     "current_user",
	"user":             "current_user",
}

// FunctionNames returns all PostgreSQL function names that have DuckDB mappings.
func FunctionNames() map[string]string {
	return functionNameMapping
}

// SpecialFunctionNames returns all function names that have special (non-rename) transformations.
func SpecialFunctionNames() map[string]bool {
	return specialFunctions
}

// Functions that need special transformation (not just renaming)
var specialFunctions = map[string]bool{
	"to_char":        true, // format string conversion PG→strftime/format
	"to_date":        true, // format string conversion PG→strptime
	"to_timestamp":   true, // format string conversion for 2-arg form
	"regexp_match":   true, // flags arg must shift past DuckDB's group slot
	"regexp_matches": true, // return type differs; flags arg handling
	"array_agg":      true, // becomes list()
	"string_to_array": true, // 3-arg nullstr form -> duckgres_string_to_array3 macro
	"log":             true, // 1-arg -> log10, 2-arg -> ln(value)/ln(base)
	"substr":          true, // PG negative/zero-start window clamping
	"substring":       true, // SQL regex FROM-pattern form -> regexp_extract
	// json_extract_path family: >1 path element becomes a nested 2-arg chain
	"json_extract_path":       true,
	"jsonb_extract_path":      true,
	"json_extract_path_text":  true,
	"jsonb_extract_path_text": true,
}

func (t *FunctionTransform) Transform(tree *pg_query.ParseResult, result *Result) (bool, error) {
	changed := false

	WalkFunc(tree, func(node *pg_query.Node) bool {
		if svf := node.GetSqlvalueFunction(); svf != nil {
			if t.transformSQLValueFunction(svf) {
				changed = true
			}
			return true
		}
		if fc := node.GetFuncCall(); fc != nil {
			// 2-arg log(base, value) -> ln(value) / ln(base)
			// Must happen here because it replaces the FuncCall node with an A_Expr
			if t.isLogTwoArg(fc) {
				t.replaceLogWithLnDivision(node, fc)
				changed = true
				return true
			}
			// Compat rewrites that replace the whole FuncCall node (format, 3-arg
			// date_trunc, overlay, isfinite-interval) must run here, where node is
			// available. See functions_compat.go.
			if t.replaceCompatFuncNode(node, fc) {
				changed = true
				return true
			}
			if t.transformFuncCall(fc) {
				changed = true
			}
		}
		return true
	})

	return changed, nil
}

// transformSQLValueFunction rewrites the precision forms LOCALTIME(p),
// LOCALTIMESTAMP(p), CURRENT_TIME(p) and CURRENT_TIMESTAMP(p) to their bare
// same-family keywords, which DuckDB executes natively. DuckDB has no TIME(p)
// typmod, so the fractional precision is dropped (unavoidable). Same-family
// only — LOCALTIME* and CURRENT_TIME* are typed differently (TIME vs TIME WITH
// TIME ZONE). Bare keyword forms are left untouched.
func (t *FunctionTransform) transformSQLValueFunction(svf *pg_query.SQLValueFunction) bool {
	var op pg_query.SQLValueFunctionOp
	switch svf.Op {
	case pg_query.SQLValueFunctionOp_SVFOP_LOCALTIME_N:
		op = pg_query.SQLValueFunctionOp_SVFOP_LOCALTIME
	case pg_query.SQLValueFunctionOp_SVFOP_LOCALTIMESTAMP_N:
		op = pg_query.SQLValueFunctionOp_SVFOP_LOCALTIMESTAMP
	case pg_query.SQLValueFunctionOp_SVFOP_CURRENT_TIME_N:
		op = pg_query.SQLValueFunctionOp_SVFOP_CURRENT_TIME
	case pg_query.SQLValueFunctionOp_SVFOP_CURRENT_TIMESTAMP_N:
		op = pg_query.SQLValueFunctionOp_SVFOP_CURRENT_TIMESTAMP
	default:
		return false
	}
	svf.Op = op
	svf.Typmod = -1
	return true
}

func (t *FunctionTransform) transformFuncCall(fc *pg_query.FuncCall) bool {
	if fc == nil || len(fc.Funcname) == 0 {
		return false
	}

	// Get function name (last element, ignoring schema prefix)
	var funcName string
	var funcNameIdx int
	for i, name := range fc.Funcname {
		if str := name.GetString_(); str != nil {
			funcName = strings.ToLower(str.Sval)
			funcNameIdx = i
		}
	}

	if funcName == "" {
		return false
	}

	// Check for simple name mapping
	if newName, ok := functionNameMapping[funcName]; ok {
		if str := fc.Funcname[funcNameIdx].GetString_(); str != nil {
			str.Sval = newName
		}

		// array_upper(arr, dim) and array_length(arr, dim) take a dimension
		// parameter that DuckDB's len() doesn't accept. Strip the second arg.
		if (funcName == "array_upper" || funcName == "array_length") && len(fc.Args) == 2 {
			fc.Args = fc.Args[:1]
		}

		// Remove schema prefix if present, BUT preserve pg_catalog for functions
		// using SQL syntax (COERCE_SQL_SYNTAX) like EXTRACT(field FROM source)
		// because the deparser only outputs the special syntax with the prefix.
		// However, only preserve the prefix when the function name stays the same.
		// If we rename the function (like btrim -> trim), the deparser won't recognize
		// it as SQL syntax anymore, so we must strip the prefix.
		preservePrefix := fc.Funcformat == pg_query.CoercionForm_COERCE_SQL_SYNTAX && funcName == newName
		if len(fc.Funcname) > 1 && !preservePrefix {
			if first := fc.Funcname[0].GetString_(); first != nil {
				schema := strings.ToLower(first.Sval)
				if schema == "pg_catalog" || schema == "public" {
					fc.Funcname = fc.Funcname[1:]
				}
			}
		}

		return true
	}

	// Handle special transformations
	if specialFunctions[funcName] {
		return t.handleSpecialFunction(fc, funcName, funcNameIdx)
	}

	return false
}

func (t *FunctionTransform) handleSpecialFunction(fc *pg_query.FuncCall, funcName string, funcNameIdx int) bool {
	switch funcName {
	case "array_agg":
		// PostgreSQL array_agg() -> DuckDB list()
		if str := fc.Funcname[funcNameIdx].GetString_(); str != nil {
			str.Sval = "list"
		}
		if len(fc.Funcname) > 1 {
			fc.Funcname = fc.Funcname[funcNameIdx:]
		}
		return true

	case "string_to_array":
		// PostgreSQL string_to_array(string, delimiter)
		// -> DuckDB string_split(string, delimiter).
		// The 3-arg (nullstr) form has no string_split equivalent; it routes
		// to the duckgres_string_to_array3 macro (server/catalog.go).
		if len(fc.Args) == 3 {
			renameFuncAndStripPrefix(fc, funcNameIdx, "duckgres_string_to_array3")
			return true
		}
		renameFuncAndStripPrefix(fc, funcNameIdx, "string_split")
		return true

	case "regexp_match":
		// PostgreSQL regexp_match(s, p[, flags]) -> regexp_extract(s, p[, 0, flags]).
		// DuckDB's 3rd positional slot is the group index, so a PG flags string
		// must shift to the 4th slot with an explicit group 0.
		renameFuncAndStripPrefix(fc, funcNameIdx, "regexp_extract")
		if len(fc.Args) == 3 {
			flags := fc.Args[2]
			fc.Args = append(fc.Args[:2], intConstNode(0), flags)
		}
		return true

	case "regexp_matches":
		// PostgreSQL regexp_matches returns setof text[]
		// DuckDB regexp_extract_all returns list
		// For simple cases, this mapping works
		renameFuncAndStripPrefix(fc, funcNameIdx, "regexp_extract_all")
		if len(fc.Args) == 3 {
			// Strip 'g' from the flags: regexp_extract_all is already global
			// and DuckDB rejects 'g' outside regexp_replace. The remaining
			// flags shift past the group-index slot (explicit group 0).
			if ac := fc.Args[2].GetAConst(); ac != nil && ac.GetSval() != nil {
				rest := strings.ReplaceAll(ac.GetSval().Sval, "g", "")
				if rest == "" {
					fc.Args = fc.Args[:2]
				} else {
					flags := fc.Args[2]
					setStringConstant(flags, rest)
					fc.Args = append(fc.Args[:2], intConstNode(0), flags)
				}
			} else {
				// Non-literal flags: strip 'g' at runtime. DuckDB constant-folds
				// the replace(); truly non-constant flags fail with its clear
				// "Regex options field must be a constant" error.
				flags := fc.Args[2]
				fc.Args = append(fc.Args[:2], intConstNode(0),
					funcCallNode("replace", flags, strConstNode("g"), strConstNode("")))
			}
		}
		return true

	case "json_extract_path", "jsonb_extract_path", "json_extract_path_text", "jsonb_extract_path_text":
		// The _text variants extract text (json_extract_string), the others
		// JSON (json_extract). With >1 path element, build a left-nested chain
		// of 2-arg calls — DuckDB has no variadic path overload, and the
		// VARCHAR[] list overload returns independent lookups (wrong shape).
		// Inner steps are always json_extract (each must return JSON).
		// NOTE (pre-existing caveat): digit-string path elements are key
		// lookups in DuckDB's VARCHAR path form, not array indexes.
		target := "json_extract"
		if strings.HasSuffix(funcName, "_text") {
			target = "json_extract_string"
		}
		renameFuncAndStripPrefix(fc, funcNameIdx, target)
		if len(fc.Args) > 2 {
			inner := funcCallNode("json_extract", fc.Args[0], fc.Args[1])
			for _, pathElem := range fc.Args[2 : len(fc.Args)-1] {
				inner = funcCallNode("json_extract", inner, pathElem)
			}
			fc.Args = []*pg_query.Node{inner, fc.Args[len(fc.Args)-1]}
		}
		return true

	case "log":
		// 1-arg log(x) -> log10(x) (2-arg is handled in Transform before this)
		renameFuncAndStripPrefix(fc, funcNameIdx, "log10")
		return true

	case "to_char":
		return t.handleToChar(fc, funcNameIdx)

	case "to_date":
		return t.handleToDate(fc, funcNameIdx)

	case "to_timestamp":
		return t.handleToTimestamp(fc, funcNameIdx)

	case "substr":
		return t.handleSubstrClamp(fc)

	case "substring":
		return t.handleSubstring(fc, funcNameIdx)

	default:
		return false
	}
}

// isLogTwoArg checks if a FuncCall is log() with exactly 2 arguments.
func (t *FunctionTransform) isLogTwoArg(fc *pg_query.FuncCall) bool {
	if len(fc.Funcname) == 0 || len(fc.Args) != 2 {
		return false
	}
	for _, name := range fc.Funcname {
		if str := name.GetString_(); str != nil && strings.ToLower(str.Sval) == "log" {
			return true
		}
	}
	return false
}

// replaceLogWithLnDivision replaces log(base, value) with ln(value) / ln(base).
func (t *FunctionTransform) replaceLogWithLnDivision(node *pg_query.Node, fc *pg_query.FuncCall) {
	base := fc.Args[0]
	value := fc.Args[1]

	makeLn := func(arg *pg_query.Node) *pg_query.Node {
		return &pg_query.Node{
			Node: &pg_query.Node_FuncCall{
				FuncCall: &pg_query.FuncCall{
					Funcname: []*pg_query.Node{
						{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: "ln"}}},
					},
					Args: []*pg_query.Node{arg},
				},
			},
		}
	}

	node.Node = &pg_query.Node_AExpr{
		AExpr: &pg_query.A_Expr{
			Kind: pg_query.A_Expr_Kind_AEXPR_OP,
			Name: []*pg_query.Node{
				{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: "/"}}},
			},
			Lexpr: makeLn(value),
			Rexpr: makeLn(base),
		},
	}
}

// handleToChar converts PostgreSQL to_char() to DuckDB equivalents.
// to_char(timestamp, format) → strftime(timestamp, converted_format)
// to_char(number, format) → format(converted_format, number)
func (t *FunctionTransform) handleToChar(fc *pg_query.FuncCall, funcNameIdx int) bool {
	if len(fc.Args) != 2 {
		return false
	}

	// Try to get the format string (second argument)
	formatStr := extractStringConstant(fc.Args[1])
	if formatStr == "" {
		// Can't determine format at parse time — default to strftime for timestamps
		renameFuncAndStripPrefix(fc, funcNameIdx, "strftime")
		return true
	}

	if isDateFormat(formatStr) {
		// Date/time formatting: to_char(ts, fmt) → strftime(ts, converted_fmt)
		converted := pgDateFormatToStrftime(formatStr)
		setStringConstant(fc.Args[1], converted)
		renameFuncAndStripPrefix(fc, funcNameIdx, "strftime")
	} else {
		// Number formatting: to_char(num, fmt) → format(converted_fmt, num)
		converted := pgNumberFormatToDuckDB(formatStr)
		setStringConstant(fc.Args[1], converted)
		renameFuncAndStripPrefix(fc, funcNameIdx, "format")
		// Swap args: PG to_char(value, fmt) → DuckDB format(fmt, value)
		fc.Args[0], fc.Args[1] = fc.Args[1], fc.Args[0]
	}
	return true
}

// handleToDate converts PostgreSQL to_date(text, format) to strptime with converted format.
func (t *FunctionTransform) handleToDate(fc *pg_query.FuncCall, funcNameIdx int) bool {
	if len(fc.Args) != 2 {
		return false
	}
	formatStr := extractStringConstant(fc.Args[1])
	if formatStr != "" {
		setStringConstant(fc.Args[1], pgDateFormatToStrftime(formatStr))
	}
	renameFuncAndStripPrefix(fc, funcNameIdx, "strptime")
	return true
}

// handleToTimestamp converts 2-arg PostgreSQL to_timestamp(text, format) to strptime.
// 1-arg to_timestamp(epoch) is left unchanged (DuckDB handles it natively).
func (t *FunctionTransform) handleToTimestamp(fc *pg_query.FuncCall, funcNameIdx int) bool {
	if len(fc.Args) != 2 {
		// 1-arg form: to_timestamp(epoch) — DuckDB handles natively
		return false
	}
	formatStr := extractStringConstant(fc.Args[1])
	if formatStr != "" {
		setStringConstant(fc.Args[1], pgDateFormatToStrftime(formatStr))
	}
	renameFuncAndStripPrefix(fc, funcNameIdx, "strptime")
	return true
}

// renameFuncAndStripPrefix renames a function and removes any pg_catalog/public schema prefix.
func renameFuncAndStripPrefix(fc *pg_query.FuncCall, funcNameIdx int, newName string) {
	if str := fc.Funcname[funcNameIdx].GetString_(); str != nil {
		str.Sval = newName
	}
	if len(fc.Funcname) > 1 {
		fc.Funcname = fc.Funcname[funcNameIdx:]
	}
}

// extractStringConstant extracts the string value from an AST node if it's a string constant.
func extractStringConstant(node *pg_query.Node) string {
	if node == nil {
		return ""
	}
	if ac := node.GetAConst(); ac != nil {
		if sval := ac.GetSval(); sval != nil {
			return sval.Sval
		}
	}
	return ""
}

// setStringConstant sets the string value of an AST node that is a string constant.
func setStringConstant(node *pg_query.Node, value string) {
	if node == nil {
		return
	}
	if ac := node.GetAConst(); ac != nil {
		if sval := ac.GetSval(); sval != nil {
			sval.Sval = value
		}
	}
}

// isDateFormat checks if a PG format string is a date/time format (vs number format).
func isDateFormat(format string) bool {
	upper := strings.ToUpper(format)
	dateSpecifiers := []string{
		"YYYY", "YY", "DD", "HH", "SS", "MON", "MONTH", "DAY", "DY",
		"TZ", "AM", "PM", "A.M.", "P.M.", "DDD", "IW", "WW", "IYYY",
	}
	for _, s := range dateSpecifiers {
		if strings.Contains(upper, s) {
			return true
		}
	}
	// MI is ambiguous (minute in date, minus-sign-after in number).
	// If there are other date specifiers, it's already detected above.
	// If MI appears alone with no digit placeholders (9, 0), treat as date.
	if strings.Contains(upper, "MI") && !strings.ContainsAny(upper, "90") {
		return true
	}
	return false
}

// pgDateFormatToStrftime converts PostgreSQL date/time format specifiers to strftime/strptime format.
// Processes left-to-right with longest-match-first to avoid ambiguity.
func pgDateFormatToStrftime(pgFormat string) string {
	type spec struct {
		pg, sf string
	}
	// Ordered by length descending, then alphabetically for same length.
	specifiers := []spec{
		// 5 chars
		{"MONTH", "%B"}, {"month", "%B"}, {"Month", "%B"},
		// 4 chars
		{"A.M.", "%p"}, {"P.M.", "%p"}, {"a.m.", "%p"}, {"p.m.", "%p"},
		{"YYYY", "%Y"}, {"yyyy", "%Y"},
		{"IYYY", "%G"}, {"iyyy", "%G"},
		{"HH24", "%H"}, {"hh24", "%H"},
		{"HH12", "%I"}, {"hh12", "%I"},
		{"SSSS", ""}, {"ssss", ""},
		// 3 chars
		{"MON", "%b"}, {"Mon", "%b"}, {"mon", "%b"},
		{"DAY", "%A"}, {"Day", "%A"}, {"day", "%A"},
		{"DDD", "%j"}, {"ddd", "%j"},
		// 2 chars
		{"HH", "%I"}, {"hh", "%I"},
		{"YY", "%y"}, {"yy", "%y"},
		{"MM", "%m"},
		{"MI", "%M"}, {"mi", "%M"},
		{"DD", "%d"}, {"dd", "%d"},
		{"SS", "%S"}, {"ss", "%S"},
		{"MS", "%g"}, {"ms", "%g"},
		{"US", "%f"}, {"us", "%f"},
		{"AM", "%p"}, {"PM", "%p"}, {"am", "%p"}, {"pm", "%p"},
		{"TZ", "%Z"}, {"tz", "%Z"},
		{"OF", "%z"}, {"of", "%z"},
		{"IW", "%V"}, {"iw", "%V"},
		{"WW", "%U"}, {"ww", "%U"},
		{"DY", "%a"}, {"Dy", "%a"}, {"dy", "%a"},
		{"FM", ""}, {"fm", ""},
		{"CC", ""}, {"cc", ""},
		// Note: Single-char specifiers D (day of week), W (week of month),
		// Q (quarter), J (Julian day) are intentionally omitted — they're
		// too aggressive and can match stray letters in literal text.
	}

	var result strings.Builder
	i := 0
	for i < len(pgFormat) {
		// Handle quoted literal text
		if pgFormat[i] == '"' {
			i++
			for i < len(pgFormat) && pgFormat[i] != '"' {
				result.WriteByte(pgFormat[i])
				i++
			}
			if i < len(pgFormat) {
				i++ // skip closing quote
			}
			continue
		}

		matched := false
		for _, s := range specifiers {
			if i+len(s.pg) <= len(pgFormat) && pgFormat[i:i+len(s.pg)] == s.pg {
				result.WriteString(s.sf)
				i += len(s.pg)
				matched = true
				break
			}
		}
		if !matched {
			result.WriteByte(pgFormat[i])
			i++
		}
	}
	return result.String()
}

// pgNumberFormatToDuckDB converts PostgreSQL number format specifiers to DuckDB format() syntax.
// PG format: '999,999.99' → DuckDB: '{:,.2f}'
func pgNumberFormatToDuckDB(pgFormat string) string {
	upper := strings.ToUpper(strings.ReplaceAll(strings.ReplaceAll(pgFormat, "FM", ""), "fm", ""))

	hasComma := strings.ContainsAny(upper, ",G")

	// Count decimal places (digits after . or D)
	decimalPlaces := 0
	dotIdx := strings.IndexAny(upper, ".D")
	if dotIdx >= 0 {
		for i := dotIdx + 1; i < len(upper); i++ {
			if upper[i] == '9' || upper[i] == '0' {
				decimalPlaces++
			}
		}
	}

	commaFlag := ""
	if hasComma {
		commaFlag = ","
	}

	prefix := ""
	if strings.Contains(upper, "$") || strings.Contains(upper, "L") {
		prefix = "$"
	}

	// Check for EEEE (scientific notation)
	if strings.Contains(upper, "EEEE") {
		return fmt.Sprintf("%s{:%s.%de}", prefix, commaFlag, decimalPlaces)
	}

	return fmt.Sprintf("%s{:%s.%df}", prefix, commaFlag, decimalPlaces)
}
