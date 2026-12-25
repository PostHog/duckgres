package pgbinary

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math/big"
	"strconv"
	"strings"
	"testing"
)

func binaryCopy(t *testing.T, extension []byte, rows [][][]byte) []byte {
	t.Helper()
	var out bytes.Buffer
	out.Write([]byte("PGCOPY\n\xff\r\n\x00"))
	if err := binary.Write(&out, binary.BigEndian, uint32(0)); err != nil {
		t.Fatal(err)
	}
	if err := binary.Write(&out, binary.BigEndian, uint32(len(extension))); err != nil {
		t.Fatal(err)
	}
	out.Write(extension)
	for _, row := range rows {
		if err := binary.Write(&out, binary.BigEndian, int16(len(row))); err != nil {
			t.Fatal(err)
		}
		for _, field := range row {
			if field == nil {
				if err := binary.Write(&out, binary.BigEndian, int32(-1)); err != nil {
					t.Fatal(err)
				}
				continue
			}
			if err := binary.Write(&out, binary.BigEndian, int32(len(field))); err != nil {
				t.Fatal(err)
			}
			out.Write(field)
		}
	}
	if err := binary.Write(&out, binary.BigEndian, int16(-1)); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func numeric(t *testing.T, value string) []byte {
	t.Helper()
	neg := strings.HasPrefix(value, "-")
	value = strings.TrimPrefix(value, "-")
	parts := strings.SplitN(value, ".", 2)
	var scale uint16
	digits := parts[0]
	if len(parts) == 2 {
		if len(parts[1]) > int(^uint16(0)) {
			t.Fatalf("test NUMERIC scale is too large: %d", len(parts[1]))
		}
		scale = uint16(len(parts[1]))
		digits += parts[1]
	}
	unscaled, ok := new(big.Int).SetString(digits, 10)
	if !ok {
		t.Fatalf("invalid test numeric %q", value)
	}
	return encodeNumeric(unscaled, neg, scale)
}

func TestParseNumericFormattedLen(t *testing.T) {
	for _, tt := range []struct {
		name   string
		weight int16
		sign   uint16
		scale  uint16
		digits []uint16
		want   string
	}{
		{"implicit integer groups", 2, numericNegative, 0, []uint16{42}, "-4200000000"},
		{"implicit fractional groups", -2, numericPositive, 9, []uint16{23}, "0.000000230"},
		{"leading zero group", 2, numericPositive, 2, []uint16{0, 12, 3456, 7000}, "123456.70"},
		{"partial final group", -1, numericNegative, 3, []uint16{1234}, "-0.123"},
		{"truncated to zero", -1, numericNegative, 3, []uint16{1, 9000}, "0.000"},
		{"signed zero", 0, numericNegative, 5, nil, "0.00000"},
		{"infinity", 0, numericNegInf, 0, nil, "-Infinity"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			payload := make([]byte, 0, 8+2*len(tt.digits))
			for _, field := range []uint16{uint16(len(tt.digits)), uint16(tt.weight), tt.sign, tt.scale} {
				payload = binary.BigEndian.AppendUint16(payload, field)
			}
			for _, digit := range tt.digits {
				payload = binary.BigEndian.AppendUint16(payload, digit)
			}
			value, err := ParseNumeric(payload)
			if err != nil {
				t.Fatal(err)
			}
			if got := value.FormattedLen(); got != len(tt.want) {
				t.Errorf("FormattedLen() = %d, want %d", got, len(tt.want))
			}
			if got := value.String(); got != tt.want {
				t.Errorf("String() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParseNumericMaximumFormattedLen(t *testing.T) {
	payload := make([]byte, 0, 10)
	for _, field := range []uint16{1, 32767, numericNegative, 16383, 9999} {
		payload = binary.BigEndian.AppendUint16(payload, field)
	}
	value, err := ParseNumeric(payload)
	if err != nil {
		t.Fatal(err)
	}
	if got := value.FormattedLen(); got != 147457 {
		t.Fatalf("FormattedLen() = %d, want 147457", got)
	}
}

func TestInspectRejectsTupleWidthMismatch(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{{[]byte("one"), []byte("two")}})
	_, err := Inspect(bytes.NewReader(payload), Schema{Columns: []Column{{}}})
	if err == nil || !strings.Contains(err.Error(), "row 1 has 2 fields, expected 1") {
		t.Fatalf("Inspect() error = %v, want tuple-width error", err)
	}
}

func TestInspectRejectsFixedWidthFieldLengthMismatch(t *testing.T) {
	for _, tt := range []struct {
		typeName string
		field    []byte
		want     int
	}{
		{typeName: "BOOLEAN", field: make([]byte, 8), want: 1},
		{typeName: "BIGINT", field: make([]byte, 2), want: 8},
		{typeName: "DOUBLE", field: make([]byte, 4), want: 8},
		{typeName: "DATE", field: make([]byte, 8), want: 4},
		{typeName: "TIMESTAMP", field: make([]byte, 4), want: 8},
		{typeName: "TIMESTAMPTZ", field: make([]byte, 4), want: 8},
	} {
		t.Run(tt.typeName, func(t *testing.T) {
			schema, err := SchemaFromDatabaseTypes([]string{tt.typeName})
			if err != nil {
				t.Fatal(err)
			}
			payload := binaryCopy(t, nil, [][][]byte{{tt.field}})
			_, err = Inspect(bytes.NewReader(payload), schema)
			want := tt.typeName + " field length "
			if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "expected "+strconv.Itoa(tt.want)) {
				t.Fatalf("Inspect() error = %v, want %s width %d", err, tt.typeName, tt.want)
			}
		})
	}
}

func TestInspectAllowsNullFixedWidthField(t *testing.T) {
	schema, err := SchemaFromDatabaseTypes([]string{"BIGINT"})
	if err != nil {
		t.Fatal(err)
	}
	payload := binaryCopy(t, nil, [][][]byte{{nil}})
	if _, err := Inspect(bytes.NewReader(payload), schema); err != nil {
		t.Fatal(err)
	}
}

func TestSchemaFromDatabaseTypesPreservesTupleWidthAndNumericTypmod(t *testing.T) {
	schema, err := SchemaFromDatabaseTypes([]string{
		"BIGINT", "DECIMAL(18,4)", "NUMERIC(9, 2)", "VARCHAR",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(schema.Columns) != 4 {
		t.Fatalf("columns = %d, want 4", len(schema.Columns))
	}
	if schema.Columns[0].Numeric != nil || schema.Columns[3].Numeric != nil {
		t.Fatal("non-numeric columns unexpectedly have numeric typmods")
	}
	for index, want := range []Numeric{{Precision: 18, Scale: 4}, {Precision: 9, Scale: 2}} {
		got := schema.Columns[index+1].Numeric
		if got == nil || *got != want {
			t.Fatalf("column %d NUMERIC = %#v, want %#v", index+2, got, want)
		}
	}
}

func TestSchemaFromDatabaseTypesRejectsUnparameterizedNumeric(t *testing.T) {
	_, err := SchemaFromDatabaseTypes([]string{"NUMERIC"})
	if err == nil || !strings.Contains(err.Error(), "precision and scale") {
		t.Fatalf("SchemaFromDatabaseTypes() error = %v, want typmod error", err)
	}
}

func TestSchemaFromDatabaseTypesRejectsNumericScaleOutsideWireRange(t *testing.T) {
	_, err := SchemaFromDatabaseTypes([]string{"NUMERIC(38,65536)"})
	if err == nil || !strings.Contains(err.Error(), "invalid NUMERIC type") {
		t.Fatalf("SchemaFromDatabaseTypes() error = %v, want wire-scale range error", err)
	}
}

func TestInspectRequiresCompleteTrailerAndNoTrailingBytes(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{{[]byte("one")}})
	for _, tt := range []struct {
		name    string
		payload []byte
		want    string
	}{
		{name: "missing trailer", payload: payload[:len(payload)-2], want: "trailer"},
		{name: "truncated trailer", payload: payload[:len(payload)-1], want: "trailer"},
		{name: "trailing bytes", payload: append(append([]byte{}, payload...), 0), want: "trailing data"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Inspect(bytes.NewReader(tt.payload), Schema{Columns: []Column{{}}})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Inspect() error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestInspectProtocolCompletedAcceptsMissingTrailerAtTupleBoundary(t *testing.T) {
	for _, tt := range []struct {
		name string
		rows [][][]byte
	}{
		{name: "zero rows"},
		{name: "one row", rows: [][][]byte{{[]byte("one")}}},
		{name: "multiple rows with null", rows: [][][]byte{{[]byte("one")}, {nil}, {[]byte("three")}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			canonical := binaryCopy(t, nil, tt.rows)
			trailerless := canonical[:len(canonical)-2]

			inspection, err := InspectProtocolCompleted(bytes.NewReader(trailerless), Schema{Columns: []Column{{}}})
			if err != nil {
				t.Fatalf("InspectProtocolCompleted() error = %v", err)
			}
			if inspection.Rows != int64(len(tt.rows)) {
				t.Fatalf("InspectProtocolCompleted() rows = %d, want %d", inspection.Rows, len(tt.rows))
			}
			if !inspection.NeedsRewrite {
				t.Fatal("InspectProtocolCompleted() did not request a canonical trailer rewrite")
			}

			var rewritten bytes.Buffer
			rows, err := RewriteProtocolCompleted(&rewritten, bytes.NewReader(trailerless), Schema{Columns: []Column{{}}})
			if err != nil {
				t.Fatalf("RewriteProtocolCompleted() error = %v", err)
			}
			if rows != int64(len(tt.rows)) {
				t.Fatalf("RewriteProtocolCompleted() rows = %d, want %d", rows, len(tt.rows))
			}
			if !bytes.Equal(rewritten.Bytes(), canonical) {
				t.Fatalf("RewriteProtocolCompleted() output differs\n got: %x\nwant: %x", rewritten.Bytes(), canonical)
			}
		})
	}
}

func TestProtocolCompletedParsingPreservesExplicitTrailer(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{{[]byte("one")}})
	schema := Schema{Columns: []Column{{}}}

	inspection, err := InspectProtocolCompleted(bytes.NewReader(payload), schema)
	if err != nil {
		t.Fatalf("InspectProtocolCompleted() error = %v", err)
	}
	if inspection.NeedsRewrite {
		t.Fatal("InspectProtocolCompleted() requested rewrite for canonical input")
	}

	var rewritten bytes.Buffer
	if _, err := RewriteProtocolCompleted(&rewritten, bytes.NewReader(payload), schema); err != nil {
		t.Fatalf("RewriteProtocolCompleted() error = %v", err)
	}
	if !bytes.Equal(rewritten.Bytes(), payload) {
		t.Fatalf("RewriteProtocolCompleted() doubled or changed the trailer\n got: %x\nwant: %x", rewritten.Bytes(), payload)
	}
}

func TestProtocolCompletedParsingRejectsMalformedTerminationAndTruncation(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{{[]byte("one")}})
	headerLength := len(copySignature) + 4 + 4
	for _, tt := range []struct {
		name    string
		payload []byte
		want    string
	}{
		{name: "half trailer", payload: payload[:len(payload)-1], want: "trailer"},
		{name: "half field count", payload: payload[:headerLength+1], want: "trailer"},
		{name: "missing field length", payload: payload[:headerLength+2], want: "truncated field length"},
		{name: "partial field length", payload: payload[:headerLength+2+3], want: "truncated field length"},
		{name: "missing field payload", payload: payload[:headerLength+2+4], want: "truncated field data"},
		{name: "partial field payload", payload: payload[:headerLength+2+4+2], want: "truncated field data"},
		{name: "data after explicit trailer", payload: append(append([]byte{}, payload...), 0), want: "trailing data"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := InspectProtocolCompleted(bytes.NewReader(tt.payload), Schema{Columns: []Column{{}}})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("InspectProtocolCompleted() error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestInspectRejectsTruncatedFramingAtEveryBoundary(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{{[]byte("one")}})
	headerLength := len(copySignature) + 4 + 4
	invalidSignature := append([]byte{}, payload...)
	invalidSignature[0] ^= 0xff

	truncatedExtension := append([]byte{}, payload[:len(copySignature)+4]...)
	var extensionLength [4]byte
	binary.BigEndian.PutUint32(extensionLength[:], 4)
	truncatedExtension = append(truncatedExtension, extensionLength[:]...)
	truncatedExtension = append(truncatedExtension, 0xaa, 0xbb)

	for _, tt := range []struct {
		name    string
		payload []byte
		want    string
	}{
		{
			name:    "signature",
			payload: payload[:len(copySignature)-1],
			want:    "header",
		},
		{
			name:    "signature contents",
			payload: invalidSignature,
			want:    "signature",
		},
		{
			name:    "flags",
			payload: payload[:len(copySignature)+3],
			want:    "flags",
		},
		{
			name:    "extension length",
			payload: payload[:len(copySignature)+4+3],
			want:    "header extension length",
		},
		{
			name:    "extension payload",
			payload: truncatedExtension,
			want:    "truncated PostgreSQL binary COPY header extension",
		},
		{
			name:    "row field count",
			payload: payload[:headerLength+1],
			want:    "trailer",
		},
		{
			name:    "field length",
			payload: payload[:headerLength+2+3],
			want:    "row 1 column 1 has truncated field length",
		},
		{
			name:    "field payload",
			payload: payload[:headerLength+2+4+2],
			want:    "row 1 column 1 has truncated field data",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Inspect(bytes.NewReader(tt.payload), Schema{Columns: []Column{{}}})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Inspect() error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestInspectRejectsInvalidNegativeRowFraming(t *testing.T) {
	headerLength := len(copySignature) + 4 + 4
	for _, tt := range []struct {
		name   string
		mutate func([]byte)
		want   string
	}{
		{
			name: "field count",
			mutate: func(payload []byte) {
				binary.BigEndian.PutUint16(payload[headerLength:headerLength+2], uint16(0xfffe))
			},
			want: "invalid field count -2",
		},
		{
			name: "field length",
			mutate: func(payload []byte) {
				binary.BigEndian.PutUint32(payload[headerLength+2:headerLength+6], uint32(0xfffffffe))
			},
			want: "invalid field length -2",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			payload := binaryCopy(t, nil, [][][]byte{{[]byte("one")}})
			tt.mutate(payload)
			_, err := Inspect(bytes.NewReader(payload), Schema{Columns: []Column{{}}})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Inspect() error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestInspectRejectsMalformedNumericFraming(t *testing.T) {
	schema := Schema{Columns: []Column{{Numeric: &Numeric{Precision: 18, Scale: 2}}}}
	for _, tt := range []struct {
		name   string
		field  []byte
		mutate func([]byte)
		want   string
	}{
		{
			name:  "shorter than numeric header",
			field: []byte{0, 0, 0, 0, 0, 0, 0},
			want:  "smaller than the 8-byte header",
		},
		{
			name:  "ndigits disagrees with field length",
			field: numeric(t, "1.23"),
			mutate: func(field []byte) {
				binary.BigEndian.PutUint16(field[0:2], 3)
			},
			want: "does not match ndigits 3",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			field := append([]byte{}, tt.field...)
			if tt.mutate != nil {
				tt.mutate(field)
			}
			payload := binaryCopy(t, nil, [][][]byte{{field}})
			_, err := Inspect(bytes.NewReader(payload), schema)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Inspect() error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestInspectRejectsTruncatedNumericPayload(t *testing.T) {
	schema := Schema{Columns: []Column{{Numeric: &Numeric{Precision: 18, Scale: 2}}}}
	payload := binaryCopy(t, nil, [][][]byte{{numeric(t, "1.23")}})
	numericPayloadOffset := len(copySignature) + 4 + 4 + 2 + 4

	for _, tt := range []struct {
		name        string
		bytesToKeep int
	}{
		{name: "numeric header", bytesToKeep: 7},
		{name: "numeric digits", bytesToKeep: 9},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Inspect(
				bytes.NewReader(payload[:numericPayloadOffset+tt.bytesToKeep]),
				schema,
			)
			if err == nil || !strings.Contains(err.Error(), "invalid NUMERIC") || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("Inspect() error = %v, want truncated NUMERIC framing error", err)
			}
		})
	}
}

func TestInspectDetectsNumericScaleMismatch(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{
		{numeric(t, "1.2")},
		{numeric(t, "1.2345")},
	})
	inspection, err := Inspect(bytes.NewReader(payload), Schema{Columns: []Column{
		{Numeric: &Numeric{Precision: 18, Scale: 2}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if !inspection.NeedsRewrite {
		t.Fatal("Inspect() did not request normalization for mismatched NUMERIC dscale")
	}
	if inspection.Rows != 2 {
		t.Fatalf("Inspect() rows = %d, want 2", inspection.Rows)
	}
}

func TestRewriteNormalizesNumericScaleAndRoundsLikePostgres(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{
		{numeric(t, "1.2")},
		{numeric(t, "1.2345")},
		{numeric(t, "1.235")},
		{numeric(t, "-1.235")},
		{nil},
	})
	schema := Schema{Columns: []Column{{Numeric: &Numeric{Precision: 18, Scale: 2}}}}

	var normalized bytes.Buffer
	rows, err := Rewrite(&normalized, bytes.NewReader(payload), schema)
	if err != nil {
		t.Fatal(err)
	}
	if rows != 5 {
		t.Fatalf("Rewrite() rows = %d, want 5", rows)
	}

	want := binaryCopy(t, nil, [][][]byte{
		{numeric(t, "1.20")},
		{numeric(t, "1.23")},
		{numeric(t, "1.24")},
		{numeric(t, "-1.24")},
		{nil},
	})
	if !bytes.Equal(normalized.Bytes(), want) {
		t.Fatalf("normalized binary COPY differs\n got: %x\nwant: %x", normalized.Bytes(), want)
	}

	inspection, err := Inspect(bytes.NewReader(normalized.Bytes()), schema)
	if err != nil {
		t.Fatal(err)
	}
	if inspection.NeedsRewrite {
		t.Fatal("normalized output still requires rewrite")
	}
}

func TestRewriteRejectsNumericPrecisionOverflow(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{{numeric(t, "999.995")}})
	var normalized bytes.Buffer
	_, err := Rewrite(&normalized, bytes.NewReader(payload), Schema{Columns: []Column{
		{Numeric: &Numeric{Precision: 5, Scale: 2}},
	}})
	if err == nil || !strings.Contains(err.Error(), "exceeds DECIMAL(5,2)") {
		t.Fatalf("Rewrite() error = %v, want precision overflow", err)
	}
}

func TestInspectRejectsNumericPrecisionOverflowWhenWireScaleMatches(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{{numeric(t, "999.99")}})
	_, err := Inspect(bytes.NewReader(payload), Schema{Columns: []Column{
		{Numeric: &Numeric{Precision: 4, Scale: 2}},
	}})
	if err == nil || !strings.Contains(err.Error(), "exceeds DECIMAL(4,2)") {
		t.Fatalf("Inspect() error = %v, want precision overflow", err)
	}
}

func TestRewriteTruncatesDigitsBeyondWireScaleBeforeTargetCoercion(t *testing.T) {
	field := numeric(t, "1.2345")
	// PostgreSQL numeric_recv treats dscale as authoritative and truncates the
	// parsed base-10000 digits to it before applying the destination typmod.
	binary.BigEndian.PutUint16(field[6:8], 2)
	payload := binaryCopy(t, nil, [][][]byte{{field}})

	var normalized bytes.Buffer
	_, err := Rewrite(&normalized, bytes.NewReader(payload), Schema{Columns: []Column{
		{Numeric: &Numeric{Precision: 18, Scale: 4}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	want := binaryCopy(t, nil, [][][]byte{{numeric(t, "1.2300")}})
	if !bytes.Equal(normalized.Bytes(), want) {
		t.Fatalf("normalized binary COPY differs\n got: %x\nwant: %x", normalized.Bytes(), want)
	}
}

func TestInspectRejectsNumericDScaleOutsidePostgresMask(t *testing.T) {
	field := numeric(t, "1.2")
	binary.BigEndian.PutUint16(field[6:8], 0xffff)
	payload := binaryCopy(t, nil, [][][]byte{{field}})
	_, err := Inspect(bytes.NewReader(payload), Schema{Columns: []Column{
		{Numeric: &Numeric{Precision: 18, Scale: 2}},
	}})
	if err == nil || !strings.Contains(err.Error(), "dscale") {
		t.Fatalf("Inspect() error = %v, want invalid dscale", err)
	}
}

func TestInspectValidatesDigitsInSpecialNumericPayload(t *testing.T) {
	value := numeric(t, "1.2")
	binary.BigEndian.PutUint16(value[4:6], numericNaN)
	binary.BigEndian.PutUint16(value[8:10], 10000)
	payload := binaryCopy(t, nil, [][][]byte{{value}})
	_, err := Inspect(bytes.NewReader(payload), Schema{Columns: []Column{
		{Numeric: &Numeric{Precision: 18, Scale: 2}},
	}})
	if err == nil || !strings.Contains(err.Error(), "base-10000 digit") {
		t.Fatalf("Inspect() error = %v, want invalid digit", err)
	}
}

func TestRewriteRoundsNumericFromHigherSourceScale(t *testing.T) {
	value := numeric(t, "-0.005"+strings.Repeat("0", 48)+"1")
	payload := binaryCopy(t, nil, [][][]byte{{value}})
	var normalized bytes.Buffer
	if _, err := Rewrite(&normalized, bytes.NewReader(payload), Schema{Columns: []Column{
		{Numeric: &Numeric{Precision: 2, Scale: 2}},
	}}); err != nil {
		t.Fatal(err)
	}
	want := binaryCopy(t, nil, [][][]byte{{numeric(t, "-0.01")}})
	if !bytes.Equal(normalized.Bytes(), want) {
		t.Fatalf("normalized binary COPY differs\n got: %x\nwant: %x", normalized.Bytes(), want)
	}
}

func TestRewriteStripsHeaderExtensionForScannerCompatibility(t *testing.T) {
	payload := binaryCopy(t, []byte{1, 2, 3, 4}, [][][]byte{{[]byte("one")}})
	schema := Schema{Columns: []Column{{}}}
	inspection, err := Inspect(bytes.NewReader(payload), schema)
	if err != nil {
		t.Fatal(err)
	}
	if !inspection.NeedsRewrite {
		t.Fatal("header extension must request a scanner-compatible rewrite")
	}

	var normalized bytes.Buffer
	if _, err := Rewrite(&normalized, bytes.NewReader(payload), schema); err != nil {
		t.Fatal(err)
	}
	want := binaryCopy(t, nil, [][][]byte{{[]byte("one")}})
	if !bytes.Equal(normalized.Bytes(), want) {
		t.Fatalf("normalized header extension differs\n got: %x\nwant: %x", normalized.Bytes(), want)
	}
}

func TestInspectRejectsNegativeHeaderExtensionLength(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{{[]byte("one")}})
	binary.BigEndian.PutUint32(payload[15:19], 0xffffffff)
	_, err := Inspect(bytes.NewReader(payload), Schema{Columns: []Column{{}}})
	if err == nil || !strings.Contains(err.Error(), "negative") {
		t.Fatalf("Inspect() error = %v, want negative extension-length error", err)
	}
}

func TestRewriteClearsCompatibleLowHeaderFlags(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{{[]byte("one")}})
	binary.BigEndian.PutUint32(payload[11:15], 0x00000001)
	schema := Schema{Columns: []Column{{}}}
	inspection, err := Inspect(bytes.NewReader(payload), schema)
	if err != nil {
		t.Fatal(err)
	}
	if !inspection.NeedsRewrite {
		t.Fatal("compatible header flags must request a scanner-compatible rewrite")
	}
	var normalized bytes.Buffer
	if _, err := Rewrite(&normalized, bytes.NewReader(payload), schema); err != nil {
		t.Fatal(err)
	}
	want := binaryCopy(t, nil, [][][]byte{{[]byte("one")}})
	if !bytes.Equal(normalized.Bytes(), want) {
		t.Fatalf("normalized header flags differ\n got: %x\nwant: %x", normalized.Bytes(), want)
	}
}

func TestInspectRejectsCriticalHeaderFlags(t *testing.T) {
	payload := binaryCopy(t, nil, [][][]byte{{[]byte("one")}})
	binary.BigEndian.PutUint32(payload[11:15], 0x00010000)
	_, err := Inspect(bytes.NewReader(payload), Schema{Columns: []Column{{}}})
	if err == nil || !strings.Contains(err.Error(), "critical") {
		t.Fatalf("Inspect() error = %v, want critical-flags error", err)
	}
}
