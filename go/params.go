// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package spark

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"

	connectpb "github.com/adbc-drivers/spark/go/internal/generated"
	"github.com/adbc-drivers/spark/go/internal/sparkbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// positionalRows returns the Spark Connect literals of each bound row, one list
// per row. The query runs once per row, as ADBC binds it, with the row's values
// as its positional arguments. Spark matches them to the query's '?' markers: a
// marker with no value fails the query, and a value with no marker is unused.
// It returns nil when nothing is bound, so the query runs once with no
// arguments. A binding with no rows returns an empty, non-nil slice.
//
// Executing consumes the binding: the bound records are read and released, on
// success and on error, so the statement has no binding afterwards. The literals
// don't reference the records' buffers.
func (st *statementImpl) positionalRows(ctx context.Context) ([][]*connectpb.Expression_Literal, error) {
	if st.params == nil {
		return nil, nil
	}
	fullNanos := st.fullTimeNanos(ctx)
	params := st.params
	st.params = nil
	defer params.Release()

	rows := make([][]*connectpb.Expression_Literal, 0)
	for params.Next() {
		var err error
		rows, err = appendRowLiterals(rows, params.RecordBatch(), fullNanos)
		if err != nil {
			return nil, err
		}
	}
	if err := params.Err(); err != nil {
		return nil, err
	}
	return rows, nil
}

// appendRowLiterals appends the literals of each row of rec to rows.
func appendRowLiterals(rows [][]*connectpb.Expression_Literal, rec arrow.RecordBatch, fullNanos bool) ([][]*connectpb.Expression_Literal, error) {
	for row := range int(rec.NumRows()) {
		literals := make([]*connectpb.Expression_Literal, 0, rec.NumCols())
		for col := range int(rec.NumCols()) {
			lit, err := columnToLiteral(rec.Column(col), row, fullNanos)
			if err != nil {
				return nil, err
			}
			literals = append(literals, lit)
		}
		rows = append(rows, literals)
	}
	return rows, nil
}

// sparkVersionPattern matches the major and minor version at the start of a
// Spark version, such as "4.3.0" or "4.1.4-SNAPSHOT".
var sparkVersionPattern = regexp.MustCompile(`^(\d+)\.(\d+)`)

// keepsNanosecondTime reports whether a server with this Spark version keeps the
// nanoseconds of a TIME, which Spark 4.3 and later do. A version that doesn't
// parse reports false.
func keepsNanosecondTime(version string) bool {
	m := sparkVersionPattern.FindStringSubmatch(version)
	if m == nil {
		return false
	}
	major, errMajor := strconv.Atoi(m[1])
	minor, errMinor := strconv.Atoi(m[2])
	if errMajor != nil || errMinor != nil {
		return false
	}
	return major > 4 || (major == 4 && minor >= 3)
}

// hasTimeColumn reports whether a field of the schema is a TIME, dictionary
// encoded or not.
func hasTimeColumn(schema *arrow.Schema) bool {
	for _, field := range schema.Fields() {
		dt := field.Type
		if dict, ok := dt.(*arrow.DictionaryType); ok {
			dt = dict.ValueType
		}
		switch dt.(type) {
		case *arrow.Time32Type, *arrow.Time64Type:
			return true
		}
	}
	return false
}

// fullTimeNanos reports whether the bound TIME values keep their nanoseconds.
// Only a binding with a TIME column asks the server, and the answer is cached
// per connection. If the lookup fails or the version doesn't parse, the values
// keep microseconds, as before.
func (st *statementImpl) fullTimeNanos(ctx context.Context) bool {
	if !hasTimeColumn(st.params.Schema()) {
		return false
	}
	client, ok := st.cnxn.client.(sparkbase.SparkVersionClient)
	if !ok {
		return false
	}
	version, err := client.SparkVersion(ctx)
	if err != nil {
		st.cnxn.Logger.DebugContext(ctx, "[spark] binding TIME values as microseconds; the Spark version lookup failed", "err", err)
		return false
	}
	return keepsNanosecondTime(version)
}

// columnToLiteral converts the value at row of an Arrow array into a Spark
// Connect SQL literal. fullNanos keeps the nanoseconds of a TIME, which needs
// Spark 4.3 or later. Unsupported Arrow types return StatusNotImplemented.
func columnToLiteral(col arrow.Array, row int, fullNanos bool) (*connectpb.Expression_Literal, error) {
	if col.IsNull(row) {
		return typedNullLiteral(col.DataType(), fullNanos)
	}

	lit := &connectpb.Expression_Literal{}
	switch arr := col.(type) {
	case *array.Dictionary:
		// A dictionary-encoded value binds as the value it refers to. This
		// doesn't use arrowext.DictDecodeRecordBatch, whose cast has no
		// kernel for dictionary-encoded booleans
		// (https://github.com/apache/arrow-go/issues/1789).
		return columnToLiteral(arr.Dictionary(), arr.GetValueIndex(row), fullNanos)
	case *array.Null:
		// https://github.com/apache/arrow-go/issues/1788
		return nullLiteral(), nil
	case *array.Boolean:
		lit.LiteralType = &connectpb.Expression_Literal_Boolean{Boolean: arr.Value(row)}
	case *array.Int8:
		lit.LiteralType = &connectpb.Expression_Literal_Byte{Byte: int32(arr.Value(row))}
	case *array.Int16:
		lit.LiteralType = &connectpb.Expression_Literal_Short{Short: int32(arr.Value(row))}
	case *array.Int32:
		lit.LiteralType = &connectpb.Expression_Literal_Integer{Integer: arr.Value(row)}
	case *array.Int64:
		lit.LiteralType = &connectpb.Expression_Literal_Long{Long: arr.Value(row)}
	case *array.Uint8:
		lit.LiteralType = &connectpb.Expression_Literal_Short{Short: int32(arr.Value(row))}
	case *array.Uint16:
		lit.LiteralType = &connectpb.Expression_Literal_Integer{Integer: int32(arr.Value(row))}
	case *array.Uint32:
		lit.LiteralType = &connectpb.Expression_Literal_Long{Long: int64(arr.Value(row))}
	case *array.Uint64:
		v := arr.Value(row)
		if v > math.MaxInt64 {
			return nil, adbc.Error{
				Msg:  fmt.Sprintf("[spark] uint64 parameter %d exceeds the maximum bind value (Spark long is signed)", v),
				Code: adbc.StatusInvalidArgument,
			}
		}
		lit.LiteralType = &connectpb.Expression_Literal_Long{Long: int64(v)}
	case *array.Float16:
		// Spark has no half-precision type, so a half float binds as a float.
		lit.LiteralType = &connectpb.Expression_Literal_Float{Float: arr.Value(row).Float32()}
	case *array.Float32:
		lit.LiteralType = &connectpb.Expression_Literal_Float{Float: arr.Value(row)}
	case *array.Float64:
		lit.LiteralType = &connectpb.Expression_Literal_Double{Double: arr.Value(row)}
	// String and binary values alias the record's buffers, which are freed when
	// the record is released. Clone them so the literal outlives the binding.
	case *array.String:
		lit.LiteralType = &connectpb.Expression_Literal_String_{String_: strings.Clone(arr.Value(row))}
	case *array.LargeString:
		lit.LiteralType = &connectpb.Expression_Literal_String_{String_: strings.Clone(arr.Value(row))}
	case *array.Binary:
		lit.LiteralType = &connectpb.Expression_Literal_Binary{Binary: bytes.Clone(arr.Value(row))}
	case *array.LargeBinary:
		lit.LiteralType = &connectpb.Expression_Literal_Binary{Binary: bytes.Clone(arr.Value(row))}
	case *array.FixedSizeBinary:
		lit.LiteralType = &connectpb.Expression_Literal_Binary{Binary: bytes.Clone(arr.Value(row))}
	case *array.StringView:
		lit.LiteralType = &connectpb.Expression_Literal_String_{String_: strings.Clone(arr.Value(row))}
	case *array.BinaryView:
		lit.LiteralType = &connectpb.Expression_Literal_Binary{Binary: bytes.Clone(arr.Value(row))}
	case *array.Time32:
		tt, ok := arr.DataType().(*arrow.Time32Type)
		if !ok {
			return nil, adbc.Error{Msg: "[spark] time column has no Time32Type", Code: adbc.StatusInternal}
		}
		nanos, precision, err := timeToNanos(int64(arr.Value(row)), tt.Unit, fullNanos)
		if err != nil {
			return nil, err
		}
		lit.LiteralType = &connectpb.Expression_Literal_Time_{Time: &connectpb.Expression_Literal_Time{
			Nano:      nanos,
			Precision: &precision,
		}}
	case *array.Time64:
		tt, ok := arr.DataType().(*arrow.Time64Type)
		if !ok {
			return nil, adbc.Error{Msg: "[spark] time column has no Time64Type", Code: adbc.StatusInternal}
		}
		nanos, precision, err := timeToNanos(int64(arr.Value(row)), tt.Unit, fullNanos)
		if err != nil {
			return nil, err
		}
		lit.LiteralType = &connectpb.Expression_Literal_Time_{Time: &connectpb.Expression_Literal_Time{
			Nano:      nanos,
			Precision: &precision,
		}}
	case *array.Date32:
		lit.LiteralType = &connectpb.Expression_Literal_Date{Date: int32(arr.Value(row))}
	case *array.Date64:
		// Date64 counts milliseconds since the epoch in whole days, and Spark's
		// date literal counts days.
		const msPerDay = 24 * 60 * 60 * 1000
		lit.LiteralType = &connectpb.Expression_Literal_Date{Date: int32(int64(arr.Value(row)) / msPerDay)}
	case *array.Timestamp:
		tt, ok := arr.DataType().(*arrow.TimestampType)
		if !ok {
			return nil, adbc.Error{Msg: "[spark] timestamp column has no TimestampType", Code: adbc.StatusInternal}
		}
		micros, err := timestampToMicros(int64(arr.Value(row)), tt.Unit)
		if err != nil {
			return nil, err
		}
		// A timestamp with a time zone is an absolute instant, which is Spark's
		// TIMESTAMP. A timestamp without one is wall-clock time, which is
		// TIMESTAMP_NTZ. Both store microseconds since the epoch.
		if tt.TimeZone != "" {
			lit.LiteralType = &connectpb.Expression_Literal_Timestamp{Timestamp: micros}
		} else {
			lit.LiteralType = &connectpb.Expression_Literal_TimestampNtz{TimestampNtz: micros}
		}
	case *array.Decimal128:
		dt := arr.DataType().(*arrow.Decimal128Type)
		prec, scale := dt.Precision, dt.Scale
		lit.LiteralType = &connectpb.Expression_Literal_Decimal_{Decimal: &connectpb.Expression_Literal_Decimal{
			Value:     arr.Value(row).ToString(scale),
			Precision: &prec,
			Scale:     &scale,
		}}
	case *array.Decimal256:
		dt := arr.DataType().(*arrow.Decimal256Type)
		prec, scale := dt.Precision, dt.Scale
		lit.LiteralType = &connectpb.Expression_Literal_Decimal_{Decimal: &connectpb.Expression_Literal_Decimal{
			Value:     arr.Value(row).ToString(scale),
			Precision: &prec,
			Scale:     &scale,
		}}
	default:
		return nil, adbc.Error{
			Msg:  fmt.Sprintf("[spark] cannot bind parameter of Arrow type %s", col.DataType()),
			Code: adbc.StatusNotImplemented,
		}
	}
	return lit, nil
}

// nullLiteral returns a null literal of Spark's NULL type. It's the type of a
// column that is itself the Arrow null type, which has no value to type it by.
func nullLiteral() *connectpb.Expression_Literal {
	return &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Null{
		Null: &connectpb.DataType{Kind: &connectpb.DataType_Null{Null: &connectpb.DataType_NULL{}}},
	}}
}

// typedNullLiteral returns a null of the Spark type that the Arrow type maps to,
// so every row of a column has the same type, including the null rows. A null
// of the Arrow null type stays untyped.
func typedNullLiteral(dt arrow.DataType, fullNanos bool) (*connectpb.Expression_Literal, error) {
	if dt.ID() == arrow.NULL {
		return nullLiteral(), nil
	}
	sparkType, err := sparkDataType(dt, fullNanos)
	if err != nil {
		return nil, err
	}
	return &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Null{Null: sparkType}}, nil
}

// sparkDataType maps an Arrow type to the Spark type of the literal columnToLiteral
// makes for its values. fullNanos must match the one the values were made with,
// since it sets the precision of a TIME.
func sparkDataType(dt arrow.DataType, fullNanos bool) (*connectpb.DataType, error) {
	switch t := dt.(type) {
	case *arrow.BooleanType:
		return &connectpb.DataType{Kind: &connectpb.DataType_Boolean_{Boolean: &connectpb.DataType_Boolean{}}}, nil
	case *arrow.Int8Type:
		return &connectpb.DataType{Kind: &connectpb.DataType_Byte_{Byte: &connectpb.DataType_Byte{}}}, nil
	case *arrow.Int16Type, *arrow.Uint8Type:
		return &connectpb.DataType{Kind: &connectpb.DataType_Short_{Short: &connectpb.DataType_Short{}}}, nil
	case *arrow.Int32Type, *arrow.Uint16Type:
		return &connectpb.DataType{Kind: &connectpb.DataType_Integer_{Integer: &connectpb.DataType_Integer{}}}, nil
	case *arrow.Int64Type, *arrow.Uint32Type, *arrow.Uint64Type:
		return &connectpb.DataType{Kind: &connectpb.DataType_Long_{Long: &connectpb.DataType_Long{}}}, nil
	case *arrow.Float16Type, *arrow.Float32Type:
		return &connectpb.DataType{Kind: &connectpb.DataType_Float_{Float: &connectpb.DataType_Float{}}}, nil
	case *arrow.Float64Type:
		return &connectpb.DataType{Kind: &connectpb.DataType_Double_{Double: &connectpb.DataType_Double{}}}, nil
	case *arrow.StringType, *arrow.LargeStringType, *arrow.StringViewType:
		return &connectpb.DataType{Kind: &connectpb.DataType_String_{String_: &connectpb.DataType_String{}}}, nil
	case *arrow.BinaryType, *arrow.LargeBinaryType, *arrow.FixedSizeBinaryType, *arrow.BinaryViewType:
		return &connectpb.DataType{Kind: &connectpb.DataType_Binary_{Binary: &connectpb.DataType_Binary{}}}, nil
	case *arrow.Date32Type, *arrow.Date64Type:
		return &connectpb.DataType{Kind: &connectpb.DataType_Date_{Date: &connectpb.DataType_Date{}}}, nil
	case *arrow.TimestampType:
		if t.TimeZone != "" {
			return &connectpb.DataType{Kind: &connectpb.DataType_Timestamp_{Timestamp: &connectpb.DataType_Timestamp{}}}, nil
		}
		return &connectpb.DataType{Kind: &connectpb.DataType_TimestampNtz{TimestampNtz: &connectpb.DataType_TimestampNTZ{}}}, nil
	case *arrow.Decimal128Type:
		prec, scale := t.Precision, t.Scale
		return &connectpb.DataType{Kind: &connectpb.DataType_Decimal_{Decimal: &connectpb.DataType_Decimal{Precision: &prec, Scale: &scale}}}, nil
	case *arrow.Decimal256Type:
		prec, scale := t.Precision, t.Scale
		return &connectpb.DataType{Kind: &connectpb.DataType_Decimal_{Decimal: &connectpb.DataType_Decimal{Precision: &prec, Scale: &scale}}}, nil
	case *arrow.Time32Type:
		_, precision, err := timeToNanos(0, t.Unit, fullNanos)
		if err != nil {
			return nil, err
		}
		return &connectpb.DataType{Kind: &connectpb.DataType_Time_{Time: &connectpb.DataType_Time{Precision: &precision}}}, nil
	case *arrow.Time64Type:
		_, precision, err := timeToNanos(0, t.Unit, fullNanos)
		if err != nil {
			return nil, err
		}
		return &connectpb.DataType{Kind: &connectpb.DataType_Time_{Time: &connectpb.DataType_Time{Precision: &precision}}}, nil
	case *arrow.DictionaryType:
		return sparkDataType(t.ValueType, fullNanos)
	}
	return nil, adbc.Error{
		Msg:  fmt.Sprintf("[spark] cannot bind null parameter of Arrow type %s", dt),
		Code: adbc.StatusNotImplemented,
	}
}

// timeToNanos converts an Arrow time value to nanoseconds since midnight, and
// gives the precision Spark stores it with. Before 4.3, Spark's TIME keeps
// microseconds at most, so nanoseconds are truncated to microseconds, as
// timestamps are. With fullNanos, which Spark 4.3 and later take, nanoseconds
// are kept at precision 9.
func timeToNanos(v int64, unit arrow.TimeUnit, fullNanos bool) (int64, int32, error) {
	switch unit {
	case arrow.Second:
		return v * 1_000_000_000, 0, nil
	case arrow.Millisecond:
		return v * 1_000_000, 3, nil
	case arrow.Microsecond:
		return v * 1_000, 6, nil
	case arrow.Nanosecond:
		if fullNanos {
			return v, 9, nil
		}
		return v / 1_000 * 1_000, 6, nil
	default:
		return 0, 0, adbc.Error{
			Msg:  fmt.Sprintf("[spark] unsupported time unit %v", unit),
			Code: adbc.StatusNotImplemented,
		}
	}
}

// timestampToMicros converts an Arrow timestamp value to microseconds since the
// epoch, the unit of Spark Connect timestamp literals. It fails if the value
// overflows, and truncates nanoseconds to microseconds.
func timestampToMicros(v int64, unit arrow.TimeUnit) (int64, error) {
	switch unit {
	case arrow.Second:
		return scaleToMicros(v, 1_000_000)
	case arrow.Millisecond:
		return scaleToMicros(v, 1_000)
	case arrow.Microsecond:
		return v, nil
	case arrow.Nanosecond:
		return v / 1_000, nil
	default:
		return 0, adbc.Error{
			Msg:  fmt.Sprintf("[spark] unsupported timestamp unit %v", unit),
			Code: adbc.StatusNotImplemented,
		}
	}
}

// scaleToMicros multiplies v by factor, failing if the result overflows int64.
func scaleToMicros(v, factor int64) (int64, error) {
	if v > math.MaxInt64/factor || v < math.MinInt64/factor {
		return 0, adbc.Error{
			Msg:  fmt.Sprintf("[spark] timestamp parameter %d overflows microseconds since the epoch", v),
			Code: adbc.StatusInvalidArgument,
		}
	}
	return v * factor, nil
}

// sameColumnTypes reports whether two result schemas have the same number of
// columns and the same type for each, with nested nullability counted. Two
// things are left out. Top-level nullability: Spark marks a column with no null
// as not nullable, so a row can differ from another only there. Names: Spark
// names an unaliased expression after its literal, so "1 + ?" is "(1 + 1)" for
// one value and "(1 + 2)" for another. Batches from later rows are re-labelled
// with the advertised schema.
func sameColumnTypes(a, b *arrow.Schema) bool {
	if len(a.Fields()) != len(b.Fields()) {
		return false
	}
	for i, f := range a.Fields() {
		if !arrow.TypeEqual(f.Type, b.Field(i).Type) {
			return false
		}
	}
	return true
}

// withNullableFields returns s with every top-level field nullable. Names, types,
// field metadata and schema metadata are kept.
func withNullableFields(s *arrow.Schema) *arrow.Schema {
	fields := make([]arrow.Field, len(s.Fields()))
	for i, f := range s.Fields() {
		f.Nullable = true
		fields[i] = f
	}
	md := s.Metadata()
	return arrow.NewSchema(fields, &md)
}

// formatColumns lists the columns of a result compactly, as "(v: decimal(5, 2))".
func formatColumns(s *arrow.Schema) string {
	parts := make([]string, 0, len(s.Fields()))
	for _, f := range s.Fields() {
		parts = append(parts, f.Name+": "+f.Type.String())
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// newRowsReader executes the first row, to learn the schema, and returns a
// reader over all rows. rows must not be empty.
//
// The advertised schema is the first row's. When more than one row is bound,
// every top-level field is nullable, since a later row may hold a null where the
// first row held a value. A single row keeps its schema as it is.
func newRowsReader(open func([]*connectpb.Expression_Literal) (array.RecordReader, error), rows [][]*connectpb.Expression_Literal) (array.RecordReader, error) {
	if len(rows) == 0 {
		return nil, adbc.Error{Msg: "[spark] no parameter rows to execute", Code: adbc.StatusInternal}
	}
	first, err := open(rows[0])
	if err != nil {
		return nil, err
	}
	r := &rowsReader{open: open, rows: rows[1:], cur: first}
	r.refs.Store(1)
	if first != nil {
		r.rowSchema = first.Schema()
		r.schema = r.rowSchema
		if len(rows) > 1 {
			r.schema = withNullableFields(r.rowSchema)
		}
	}
	return r, nil
}

// rowsReader concatenates the results of one execution per bound row. Rows are
// executed as the reader is consumed, so their results stream like one query.
// Every batch it returns has the advertised schema.
type rowsReader struct {
	open func(args []*connectpb.Expression_Literal) (array.RecordReader, error)
	rows [][]*connectpb.Expression_Literal
	// schema is the advertised schema. rowSchema is row 0's own schema, which
	// later rows are compared with.
	schema    *arrow.Schema
	rowSchema *arrow.Schema
	// index is the row whose execution is current. Row 0 is the first.
	index int
	cur   array.RecordReader
	// wrapped is the current batch re-labelled with the advertised schema, if the
	// batch's own schema differs. It's released by the next Next or by Release.
	wrapped arrow.RecordBatch
	err     error
	refs    atomic.Int64
}

func (r *rowsReader) Retain() {
	r.refs.Add(1)
}

func (r *rowsReader) Release() {
	if r.refs.Add(-1) == 0 {
		r.dropWrapped()
		if r.cur != nil {
			r.cur.Release()
			r.cur = nil
		}
	}
}

func (r *rowsReader) dropWrapped() {
	if r.wrapped != nil {
		r.wrapped.Release()
		r.wrapped = nil
	}
}

func (r *rowsReader) Schema() *arrow.Schema {
	return r.schema
}

func (r *rowsReader) Next() bool {
	r.dropWrapped()
	for {
		if r.cur != nil {
			if r.cur.Next() {
				return true
			}
			if err := r.cur.Err(); err != nil {
				r.err = err
				r.cur.Release()
				r.cur = nil
				return false
			}
			r.cur.Release()
			r.cur = nil
		}
		if len(r.rows) == 0 || r.err != nil {
			return false
		}
		args := r.rows[0]
		r.rows = r.rows[1:]
		r.index++
		rdr, err := r.open(args)
		if err != nil {
			r.err = err
			return false
		}
		// A later row must have the same column types. A query whose result
		// type depends on the bound values can't return one result for them.
		if r.rowSchema != nil && rdr != nil && !sameColumnTypes(rdr.Schema(), r.rowSchema) {
			r.err = adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg: fmt.Sprintf("[spark] parameter row %d gives result columns %s, but row 0 gave %s: "+
					"a query whose result type depends on the bound values can't return one result for several rows; "+
					"execute the rows separately",
					r.index, formatColumns(rdr.Schema()), formatColumns(r.rowSchema)),
			}
			rdr.Release()
			return false
		}
		r.cur = rdr
	}
}

// RecordBatch returns the current batch with the advertised schema. A batch
// whose schema differs, such as one with another nullability or column names,
// is re-labelled. The wrapper is released by the next Next or by Release.
func (r *rowsReader) RecordBatch() arrow.RecordBatch {
	if r.cur == nil {
		return nil
	}
	rec := r.cur.RecordBatch()
	if rec == nil || r.schema == nil || rec.Schema().Equal(r.schema) {
		return rec
	}
	if r.wrapped == nil {
		r.wrapped = array.NewRecordBatch(r.schema, rec.Columns(), rec.NumRows())
	}
	return r.wrapped
}

// Record is deprecated in arrow-go; it's RecordBatch.
func (r *rowsReader) Record() arrow.RecordBatch {
	return r.RecordBatch()
}

func (r *rowsReader) Err() error {
	return r.err
}
