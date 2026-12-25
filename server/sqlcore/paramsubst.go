package sqlcore

import (
	"context"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Argument substitution for transports that cannot carry bind parameters
// (the Arrow Flight SQL executor sends each statement as plain text). Each
// canonical $n reference is replaced by a SQL literal for args[n-1]:
//
//   - The template is lexed with the engine's rules (see sqllex.go); every
//     other parameter spelling, U& forms, unterminated tokens, invalid UTF-8
//     and NUL bytes are rejected, as is any $n with n > len(args).
//   - Each argument is rendered from a closed set of Go types into a literal
//     with a fixed grammar (FormatArgLiteral).
//   - The assembled statement is lexed again and must have exactly the
//     template's tokens, in order and at their shifted offsets, with each
//     $n replaced by exactly its literal's tokens. Anything else (a token
//     merging across a replacement boundary, a new comment, a string
//     continuation, an unresolved parameter) is an internal error.
//
// Parameter errors never include statement text or argument values. Admission
// errors from a caller's render budget are returned as-is.

// LiteralKind names the grammar a substituted literal must follow.
type LiteralKind uint8

const (
	// LitNull is NULL.
	LitNull LiteralKind = iota + 1
	// LitBool is TRUE or FALSE.
	LitBool
	// LitString is a standard-conforming '...' literal with doubled quotes.
	LitString
	// LitNumber is an unsigned decimal number: digits, optional fraction,
	// optional exponent with an explicit sign.
	LitNumber
	// LitSignedNumber is a negative LitNumber in parentheses: (-3).
	LitSignedNumber
	// LitBlob is ('\xHH...'::BLOB), one \x escape per byte. Typed literals
	// are parenthesized so a token after the placeholder ($1[1],
	// $1 precision) applies to the value instead of extending the type.
	LitBlob
	// LitDouble is ('NaN'::DOUBLE), ('Infinity'::DOUBLE) or
	// ('-Infinity'::DOUBLE), parenthesized like LitBlob.
	LitDouble
)

// Literal is a rendered argument and the grammar it was rendered with.
type Literal struct {
	Kind LiteralKind
	Text string
}

// Substitution failure reasons, the label values of
// duckgres_param_substitution_failures_total.
const (
	substFailureTemplate = "template" // the statement template was rejected
	substFailureArgument = "argument" // an argument could not be rendered
	substFailureShape    = "shape"    // the post-substitution check failed
)

var paramSubstitutionFailures = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "duckgres_param_substitution_failures_total",
	Help: "Statements refused before execution because argument substitution failed, by reason (template, argument, shape). A nonzero shape count is a bug.",
}, []string{"reason"})

func init() {
	for _, r := range []string{substFailureTemplate, substFailureArgument, substFailureShape} {
		paramSubstitutionFailures.WithLabelValues(r)
	}
}

func errShape() *ParamError {
	return paramErr(sqlStateInternalError, "internal error: parameter substitution check failed")
}

// FormatArgLiteral renders one argument as a SQL literal. Only the Go types
// the wire protocol and COPY decoders produce are accepted; anything else is
// an error rather than a best-effort rendering.
func FormatArgLiteral(v any) (Literal, error) {
	switch val := v.(type) {
	case nil:
		return Literal{LitNull, "NULL"}, nil
	case string:
		return formatStringLiteral(val)
	case []byte:
		if val == nil {
			return Literal{LitNull, "NULL"}, nil
		}
		return formatBlobLiteral(val), nil
	case bool:
		if val {
			return Literal{LitBool, "TRUE"}, nil
		}
		return Literal{LitBool, "FALSE"}, nil
	case int:
		return formatSignedText(strconv.FormatInt(int64(val), 10)), nil
	case int8:
		return formatSignedText(strconv.FormatInt(int64(val), 10)), nil
	case int16:
		return formatSignedText(strconv.FormatInt(int64(val), 10)), nil
	case int32:
		return formatSignedText(strconv.FormatInt(int64(val), 10)), nil
	case int64:
		return formatSignedText(strconv.FormatInt(val, 10)), nil
	case uint:
		return Literal{LitNumber, strconv.FormatUint(uint64(val), 10)}, nil
	case uint8:
		return Literal{LitNumber, strconv.FormatUint(uint64(val), 10)}, nil
	case uint16:
		return Literal{LitNumber, strconv.FormatUint(uint64(val), 10)}, nil
	case uint32:
		return Literal{LitNumber, strconv.FormatUint(uint64(val), 10)}, nil
	case uint64:
		return Literal{LitNumber, strconv.FormatUint(val, 10)}, nil
	case float32:
		return formatFloatLiteral(float64(val), 32), nil
	case float64:
		return formatFloatLiteral(val, 64), nil
	case time.Time:
		// Same rendering as before: a plain string literal the engine casts
		// to the target type.
		return formatStringLiteral(val.Format("2006-01-02 15:04:05.999999"))
	case *big.Int:
		if val == nil {
			return Literal{LitNull, "NULL"}, nil
		}
		return formatSignedText(val.String()), nil
	default:
		return Literal{}, paramErr(sqlStateInternalError, "unsupported parameter type %T", v)
	}
}

// ArgLiteralSizeBound estimates the rendered size without materializing the
// literal. COPY uses the same estimate to size its fallback INSERT batches.
func ArgLiteralSizeBound(v any) int64 {
	switch val := v.(type) {
	case nil:
		return int64(len("NULL"))
	case string:
		return int64(len(val)) + int64(strings.Count(val, "'")) + int64(len("''"))
	case []byte:
		if val == nil {
			return int64(len("NULL"))
		}
		return 4*int64(len(val)) + int64(len("(''::BLOB)"))
	case bool:
		return int64(len("FALSE"))
	case int, int8, int16, int32, int64:
		return int64(len("(-9223372036854775808)"))
	case uint, uint8, uint16, uint32, uint64:
		return int64(len("18446744073709551615"))
	case float32, float64:
		return int64(len("(-2.2250738585072014e-308)"))
	case time.Time:
		return int64(len("'-292277022399-01-01 00:00:00.999999'"))
	case *big.Int:
		if val == nil {
			return int64(len("NULL"))
		}
		// At most BitLen/3 + 1 decimal digits, plus a sign and parentheses.
		return int64(val.BitLen())/3 + 4
	default:
		return 0 // FormatArgLiteral rejects this type.
	}
}

func formatStringLiteral(s string) (Literal, error) {
	if !utf8.ValidString(s) {
		return Literal{}, paramErr(sqlStateCharacterNotInRepertoire, "invalid byte sequence for encoding \"UTF8\" in parameter value")
	}
	if strings.IndexByte(s, 0) >= 0 {
		return Literal{}, paramErr(sqlStateCharacterNotInRepertoire, "invalid byte sequence for encoding \"UTF8\": 0x00 in parameter value")
	}
	// The engine's standard '...' literals (like standard-conforming
	// PostgreSQL) treat backslash as an ordinary character; only the quote
	// is doubled.
	quotes := strings.Count(s, "'")
	if quotes == 0 {
		return Literal{LitString, "'" + s + "'"}, nil
	}
	var sb strings.Builder
	sb.Grow(len(s) + quotes + 2)
	sb.WriteByte('\'')
	for range quotes {
		at := strings.IndexByte(s, '\'')
		sb.WriteString(s[:at])
		sb.WriteString("''")
		s = s[at+1:]
	}
	sb.WriteString(s)
	sb.WriteByte('\'')
	return Literal{LitString, sb.String()}, nil
}

const hexDigits = "0123456789abcdef"

// formatBlobLiteral renders bytes as ('\xHH\xHH...'::BLOB). The engine reads
// exactly two hex digits after each \x, so every byte needs its own escape.
// The parentheses keep a following token ($1[1]) out of the type name.
func formatBlobLiteral(b []byte) Literal {
	var sb strings.Builder
	sb.Grow(len(b)*4 + len("(''::BLOB)"))
	sb.WriteString("('")
	for _, c := range b {
		sb.WriteString(`\x`)
		sb.WriteByte(hexDigits[c>>4])
		sb.WriteByte(hexDigits[c&0x0f])
	}
	sb.WriteString("'::BLOB)")
	return Literal{LitBlob, sb.String()}
}

// formatSignedText wraps a negative number in parentheses, so a template such
// as 5-$1 can never turn into 5--3 (a comment).
func formatSignedText(s string) Literal {
	if strings.HasPrefix(s, "-") {
		return Literal{LitSignedNumber, "(" + s + ")"}
	}
	return Literal{LitNumber, s}
}

func formatFloatLiteral(f float64, bitSize int) Literal {
	switch {
	case math.IsNaN(f):
		return Literal{LitDouble, "('NaN'::DOUBLE)"}
	case math.IsInf(f, 1):
		return Literal{LitDouble, "('Infinity'::DOUBLE)"}
	case math.IsInf(f, -1):
		return Literal{LitDouble, "('-Infinity'::DOUBLE)"}
	}
	return formatSignedText(strconv.FormatFloat(f, 'g', -1, bitSize))
}

// literalTokens checks lit against its grammar and returns its tokens as the
// lexer reads them standalone. Any disagreement is a shape failure.
func literalTokens(lit Literal) ([]Token, bool) {
	if !literalTextMatches(lit) {
		return nil, false
	}
	var want []TokenKind
	switch lit.Kind {
	case LitNull, LitBool:
		want = []TokenKind{TokIdent}
	case LitString:
		want = []TokenKind{TokString}
	case LitNumber:
		want = []TokenKind{TokNumber}
	case LitSignedNumber:
		want = []TokenKind{TokPunct, TokPunct, TokNumber, TokPunct}
	case LitBlob, LitDouble:
		want = []TokenKind{TokPunct, TokString, TokPunct, TokPunct, TokIdent, TokPunct}
	default:
		return nil, false
	}
	toks, err := lexSQL(lit.Text, len(want))
	if err != nil || len(toks) != len(want) {
		return nil, false
	}
	for i, k := range want {
		if toks[i].Kind != k || toks[i].Continued {
			return nil, false
		}
	}
	if toks[0].Start != 0 || toks[len(toks)-1].End != len(lit.Text) {
		return nil, false
	}
	return toks, true
}

func literalTextMatches(lit Literal) bool {
	t := lit.Text
	switch lit.Kind {
	case LitNull:
		return t == "NULL"
	case LitBool:
		return t == "TRUE" || t == "FALSE"
	case LitString:
		return isQuotedStringText(t)
	case LitNumber:
		return isUnsignedNumberText(t)
	case LitSignedNumber:
		return len(t) > 3 && strings.HasPrefix(t, "(-") && strings.HasSuffix(t, ")") && isUnsignedNumberText(t[2:len(t)-1])
	case LitBlob:
		const prefix, suffix = "('", "'::BLOB)"
		if len(t) < len(prefix)+len(suffix) || !strings.HasPrefix(t, prefix) || !strings.HasSuffix(t, suffix) {
			return false
		}
		body := t[len(prefix) : len(t)-len(suffix)]
		if len(body)%4 != 0 {
			return false
		}
		for i := 0; i < len(body); i += 4 {
			if body[i] != '\\' || body[i+1] != 'x' || !isLowerHex(body[i+2]) || !isLowerHex(body[i+3]) {
				return false
			}
		}
		return true
	case LitDouble:
		return t == "('NaN'::DOUBLE)" || t == "('Infinity'::DOUBLE)" || t == "('-Infinity'::DOUBLE)"
	}
	return false
}

func isLowerHex(c byte) bool {
	return isSQLDigit(c) || (c >= 'a' && c <= 'f')
}

// isQuotedStringText reports whether t is '...' whose body has no NUL byte,
// is valid UTF-8, and contains quotes only as doubled pairs.
func isQuotedStringText(t string) bool {
	if len(t) < 2 || t[0] != '\'' || t[len(t)-1] != '\'' {
		return false
	}
	body := t[1 : len(t)-1]
	if !utf8.ValidString(body) || strings.IndexByte(body, 0) >= 0 {
		return false
	}
	for i := 0; i < len(body); i++ {
		if body[i] != '\'' {
			continue
		}
		if i+1 >= len(body) || body[i+1] != '\'' {
			return false
		}
		i++
	}
	return true
}

// isUnsignedNumberText reports whether t is digits[.digits][e(+|-)digits].
func isUnsignedNumberText(t string) bool {
	i := 0
	digits := func() bool {
		start := i
		for i < len(t) && isSQLDigit(t[i]) {
			i++
		}
		return i > start
	}
	if !digits() {
		return false
	}
	if i < len(t) && t[i] == '.' {
		i++
		if !digits() {
			return false
		}
	}
	if i < len(t) && t[i] == 'e' {
		i++
		if i >= len(t) || (t[i] != '+' && t[i] != '-') {
			return false
		}
		i++
		if !digits() {
			return false
		}
	}
	return i == len(t)
}

// SubstituteArgs replaces every canonical $n in template with the literal
// for args[n-1] and verifies the result (see the file comment). With no
// args, a template that references any parameter is rejected.
func SubstituteArgs(template string, args []any) (string, error) {
	sql, _, err := SubstituteArgsContext(context.Background(), template, args)
	return sql, err
}

// The Flight transport cannot carry a message over 1 GiB. Cap intermediate
// literal text and assembled SQL even for callers without a render budget.
const maxRenderedSQLBytes int64 = 1 << 30

type paramRenderBudgetKey struct{}

type paramRenderBudget struct {
	reserve func(int64) error
	release func(int64)
}

// WithParamRenderBudget enables admission for parameter rendering on ctx.
// A failed reservation does not charge any bytes.
func WithParamRenderBudget(ctx context.Context, reserve func(int64) error, release func(int64)) context.Context {
	return context.WithValue(ctx, paramRenderBudgetKey{}, paramRenderBudget{reserve: reserve, release: release})
}

func (b paramRenderBudget) charge(n int64) (release func(), err error) {
	if n == 0 || b.reserve == nil {
		return func() {}, nil
	}
	if err := b.reserve(n); err != nil {
		return nil, err
	}
	return func() { b.release(n) }, nil
}

func renderedSQLLimitError() *ParamError {
	return paramErr("54000", "parameter rendering exceeds the SQL statement size limit")
}

// SubstituteArgsContext reserves render memory before allocating literals or
// the assembled SQL. On success, release returns the bytes held for the SQL
// and its encoded request. Call it once the rendered statement has been used.
// On failure all reservations are released before returning.
func SubstituteArgsContext(ctx context.Context, template string, args []any) (string, func(), error) {
	budget, _ := ctx.Value(paramRenderBudgetKey{}).(paramRenderBudget)
	var literalBytes int64
	for _, a := range args {
		n := ArgLiteralSizeBound(a)
		if n > maxRenderedSQLBytes-literalBytes {
			return "", nil, renderedSQLLimitError()
		}
		literalBytes += n
	}
	// Each literal has a slot and up to six tokens, plus the lexer's extra
	// slot for checking that the literal did not produce another token.
	const bytesPerLiteral = int64(unsafe.Sizeof(Literal{}) + unsafe.Sizeof([]Token{}) + 7*unsafe.Sizeof(Token{}))
	releaseLiterals, err := budget.charge(literalBytes + int64(len(args))*bytesPerLiteral)
	if err != nil {
		return "", nil, err
	}
	defer releaseLiterals()

	lits := make([]Literal, len(args))
	for i, a := range args {
		lit, err := FormatArgLiteral(a)
		if err != nil {
			paramSubstitutionFailures.WithLabelValues(substFailureArgument).Inc()
			if pe, ok := err.(*ParamError); ok {
				return "", nil, &ParamError{Code: pe.Code, Msg: pe.Msg + " (parameter $" + strconv.Itoa(i+1) + ")"}
			}
			return "", nil, err
		}
		lits[i] = lit
	}
	return substituteLiterals(template, lits, budget)
}

// ValidateArgs runs SubstituteArgs and discards the statement. Callers use it
// to check every statement of a multi-step rewrite before running any.
func ValidateArgs(template string, args []any) error {
	return ValidateArgsContext(context.Background(), template, args)
}

// ValidateArgsContext validates substitution with the caller's render budget
// and releases the rendered SQL before returning.
func ValidateArgsContext(ctx context.Context, template string, args []any) error {
	_, release, err := SubstituteArgsContext(ctx, template, args)
	if err == nil {
		release()
	}
	return err
}

// SubstituteLiterals is SubstituteArgs for already-rendered literals.
func SubstituteLiterals(template string, lits []Literal) (string, error) {
	sql, _, err := substituteLiterals(template, lits, paramRenderBudget{})
	return sql, err
}

func substituteLiterals(template string, lits []Literal, budget paramRenderBudget) (string, func(), error) {
	litToks := make([][]Token, len(lits))
	for i, lit := range lits {
		toks, ok := literalTokens(lit)
		if !ok {
			paramSubstitutionFailures.WithLabelValues(substFailureShape).Inc()
			return "", nil, errShape()
		}
		litToks[i] = toks
	}

	norm := NormalizeUnicodeSpaces(template)
	toks, err := LexSQL(norm)
	if err != nil {
		paramSubstitutionFailures.WithLabelValues(substFailureTemplate).Inc()
		return "", nil, lexErrorToParamError(err)
	}

	// Size and validate all replacements before allocating the output or the
	// expected token stream. Count every occurrence of each $n.
	var replacementBytes int64
	remainingBytes := int64(len(norm))
	expectedTokens := len(toks)
	for _, tok := range toks {
		n, err := checkParamToken(norm, tok)
		if err != nil {
			paramSubstitutionFailures.WithLabelValues(substFailureTemplate).Inc()
			return "", nil, err
		}
		if n == 0 {
			continue
		}
		if n > len(lits) {
			paramSubstitutionFailures.WithLabelValues(substFailureTemplate).Inc()
			return "", nil, paramErr(sqlStateUndefinedParameter, "there is no parameter $%d", n)
		}
		size := int64(len(lits[n-1].Text))
		if size > maxRenderedSQLBytes-replacementBytes {
			return "", nil, renderedSQLLimitError()
		}
		replacementBytes += size
		remainingBytes -= int64(tok.End - tok.Start)
		expectedTokens += len(litToks[n-1]) - 1
	}
	renderedBytes := remainingBytes + replacementBytes
	if renderedBytes > maxRenderedSQLBytes {
		return "", nil, renderedSQLLimitError()
	}
	// The shape check builds two token buffers sized by the token count,
	// independent of the bytes taken by an expanded literal.
	shapeBytes := int64(expectedTokens)*int64(unsafe.Sizeof(expectedToken{})+unsafe.Sizeof(Token{})) + int64(unsafe.Sizeof(Token{}))
	releaseShape, err := budget.charge(shapeBytes)
	if err != nil {
		return "", nil, err
	}
	defer releaseShape()
	releaseSQL, err := budget.charge(2 * renderedBytes)
	if err != nil {
		return "", nil, err
	}

	var out strings.Builder
	out.Grow(int(renderedBytes))
	// expected is the token stream the assembled statement must lex to, with
	// the exact text each token must have.
	expected := make([]expectedToken, 0, expectedTokens)
	delta := 0
	prev := 0
	for _, tok := range toks {
		if tok.Kind != TokParam {
			expected = append(expected, expectedToken{
				tok:  Token{Kind: tok.Kind, Start: tok.Start + delta, End: tok.End + delta, Continued: tok.Continued},
				text: norm[tok.Start:tok.End],
			})
			continue
		}
		n, _ := PositionalParamNumber(norm[tok.Start:tok.End]) // validated during sizing
		out.WriteString(norm[prev:tok.Start])
		at := out.Len()
		lit := lits[n-1]
		out.WriteString(lit.Text)
		for _, lt := range litToks[n-1] {
			expected = append(expected, expectedToken{
				tok:  Token{Kind: lt.Kind, Start: lt.Start + at, End: lt.End + at},
				text: lit.Text[lt.Start:lt.End],
			})
		}
		delta += len(lit.Text) - (tok.End - tok.Start)
		prev = tok.End
	}
	out.WriteString(norm[prev:])
	assembled := out.String()

	if !shapeMatches(assembled, expected) {
		releaseSQL()
		paramSubstitutionFailures.WithLabelValues(substFailureShape).Inc()
		return "", nil, errShape()
	}
	return assembled, releaseSQL, nil
}

type expectedToken struct {
	tok  Token
	text string
}

// shapeMatches re-lexes the assembled statement with the same normalization
// and lexer and requires exactly the expected token stream: same count, and
// for each token the same kind, span and text. A token that merged across a
// replacement boundary, a comment or string continuation created by a
// replacement, or a parameter left unresolved all change that stream.
func shapeMatches(assembled string, expected []expectedToken) bool {
	if _, changed := duckdbStripUnicodeSpacesOnce(assembled, true); changed {
		return false
	}
	got, err := lexSQL(assembled, len(expected))
	if err != nil || len(got) != len(expected) {
		return false
	}
	for i, g := range got {
		switch g.Kind {
		case TokParam, TokNamedParam, TokQuestionParam, TokUnicodeString, TokUnicodeIdent:
			return false
		}
		if g != expected[i].tok || assembled[g.Start:g.End] != expected[i].text {
			return false
		}
	}
	return true
}
