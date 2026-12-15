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
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/adbc-drivers/driverbase-go/testutil"
	connectpb "github.com/adbc-drivers/spark/go/internal/generated"
	"github.com/adbc-drivers/spark/go/internal/sparkbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// arrayFromJSON is testutil.ArrayFromJSON with the default allocator. The array
// is released when the test ends, as with the other array helpers here.
func arrayFromJSON(t *testing.T, dt arrow.DataType, values string) arrow.Array {
	t.Helper()
	arr := testutil.ArrayFromJSON(t, memory.DefaultAllocator, dt, values)
	t.Cleanup(arr.Release)
	return arr
}

func TestColumnToLiteral(t *testing.T) {
	tzUTC := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	for _, tc := range []struct {
		name string
		arr  arrow.Array
		want *connectpb.Expression_Literal
	}{
		{"null type", arrayFromJSON(t, arrow.Null, `[null]`), nullLiteral()},
		{"boolean", arrayFromJSON(t, arrow.FixedWidthTypes.Boolean, `[true]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Boolean{Boolean: true}}},
		{"int8", arrayFromJSON(t, arrow.PrimitiveTypes.Int8, `[-7]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Byte{Byte: -7}}},
		{"int16", arrayFromJSON(t, arrow.PrimitiveTypes.Int16, `[-300]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Short{Short: -300}}},
		{"int32", arrayFromJSON(t, arrow.PrimitiveTypes.Int32, `[70000]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Integer{Integer: 70000}}},
		{"int64", arrayFromJSON(t, arrow.PrimitiveTypes.Int64, `[9000000000]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Long{Long: 9000000000}}},
		{"uint8", arrayFromJSON(t, arrow.PrimitiveTypes.Uint8, `[255]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Short{Short: 255}}},
		{"uint16", arrayFromJSON(t, arrow.PrimitiveTypes.Uint16, `[65535]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Integer{Integer: 65535}}},
		{"uint32", arrayFromJSON(t, arrow.PrimitiveTypes.Uint32, `[4294967295]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Long{Long: 4294967295}}},
		{"uint64 at int64 max", arrayFromJSON(t, arrow.PrimitiveTypes.Uint64, `[9223372036854775807]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Long{Long: 9223372036854775807}}},
		{"float32", arrayFromJSON(t, arrow.PrimitiveTypes.Float32, `[1.5]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Float{Float: 1.5}}},
		{"float64", arrayFromJSON(t, arrow.PrimitiveTypes.Float64, `[2.25]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Double{Double: 2.25}}},
		{"string", arrayFromJSON(t, arrow.BinaryTypes.String, `["a+b"]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_String_{String_: "a+b"}}},
		{"large string", arrayFromJSON(t, arrow.BinaryTypes.LargeString, `["x"]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_String_{String_: "x"}}},
		{"binary", arrayFromJSON(t, arrow.BinaryTypes.Binary, `["AQI="]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Binary{Binary: []byte{1, 2}}}},
		{"large binary", arrayFromJSON(t, arrow.BinaryTypes.LargeBinary, `["Aw=="]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Binary{Binary: []byte{3}}}},
		{"date32", arrayFromJSON(t, arrow.PrimitiveTypes.Date32, `[19000]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Date{Date: 19000}}},
		{"date64 drops time of day", arrayFromJSON(t, arrow.PrimitiveTypes.Date64, `[172800000]`), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Date{Date: 2}}},
		{"timestamp with zone", timestampArray(t, tzUTC, 1_500_000_123_456), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Timestamp{Timestamp: 1_500_000_123_456}}},
		{"timestamp without zone", timestampArray(t, &arrow.TimestampType{Unit: arrow.Microsecond}, 42), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_TimestampNtz{TimestampNtz: 42}}},
		{"timestamp seconds", timestampArray(t, &arrow.TimestampType{Unit: arrow.Second, TimeZone: "UTC"}, 3), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Timestamp{Timestamp: 3_000_000}}},
		{"timestamp millis", timestampArray(t, &arrow.TimestampType{Unit: arrow.Millisecond}, 5), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_TimestampNtz{TimestampNtz: 5_000}}},
		{"timestamp nanos truncate", timestampArray(t, &arrow.TimestampType{Unit: arrow.Nanosecond}, 1_999), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_TimestampNtz{TimestampNtz: 1}}},
		{"time32 seconds", timeArray(t, arrow.FixedWidthTypes.Time32s, 3723), timeLiteral(3723*1_000_000_000, 0)},
		{"time32 millis", timeArray(t, arrow.FixedWidthTypes.Time32ms, 1500), timeLiteral(1_500_000_000, 3)},
		{"time64 micros", timeArray(t, arrow.FixedWidthTypes.Time64us, 7), timeLiteral(7_000, 6)},
		{"time64 nanos truncate", timeArray(t, arrow.FixedWidthTypes.Time64ns, 1_999), timeLiteral(1_000, 6)},
		{"fixed size binary", fixedBinaryArray(t, 2, []byte{4, 5}), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Binary{Binary: []byte{4, 5}}}},
		{"string view", stringViewArray(t, "view"), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_String_{String_: "view"}}},
		{"binary view", binaryViewArray(t, []byte{9}), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Binary{Binary: []byte{9}}}},
		{"float16", float16Array(t, 1.5), &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Float{Float: 1.5}}},
		{"decimal128", arrayFromJSON(t, &arrow.Decimal128Type{Precision: 10, Scale: 2}, `["123.45"]`), decimalLiteral("123.45", 10, 2)},
		{"decimal256", arrayFromJSON(t, &arrow.Decimal256Type{Precision: 40, Scale: 3}, `["-0.125"]`), decimalLiteral("-0.125", 40, 3)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lit, err := columnToLiteral(tc.arr, 0, false)
			require.NoError(t, err)
			require.True(t, proto.Equal(tc.want, lit), "got %v, want %v", lit, tc.want)
		})
	}
}

func timestampArray(t *testing.T, dt *arrow.TimestampType, v int64) arrow.Array {
	t.Helper()
	bldr := array.NewTimestampBuilder(memory.DefaultAllocator, dt)
	defer bldr.Release()
	bldr.Append(arrow.Timestamp(v))
	arr := bldr.NewArray()
	t.Cleanup(arr.Release)
	return arr
}

func decimalLiteral(value string, precision, scale int32) *connectpb.Expression_Literal {
	return &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Decimal_{Decimal: &connectpb.Expression_Literal_Decimal{
		Value:     value,
		Precision: &precision,
		Scale:     &scale,
	}}}
}

func TestColumnToLiteralNullAndErrors(t *testing.T) {
	// A null of a typed column binds as a null of the column's type, so
	// every row of the column has the same type.
	lit, err := columnToLiteral(arrayFromJSON(t, arrow.PrimitiveTypes.Int64, `[null]`), 0, false)
	require.NoError(t, err)
	require.True(t, proto.Equal(typedNullOf(&connectpb.DataType{Kind: &connectpb.DataType_Long_{Long: &connectpb.DataType_Long{}}}), lit))

	// A uint64 above the signed maximum is rejected, not wrapped.
	_, err = columnToLiteral(arrayFromJSON(t, arrow.PrimitiveTypes.Uint64, `[9223372036854775808]`), 0, false)
	requireAdbcCode(t, err, adbc.StatusInvalidArgument)

	// Types outside the supported set are rejected.
	_, err = columnToLiteral(arrayFromJSON(t, arrow.ListOf(arrow.PrimitiveTypes.Int64), `[[1]]`), 0, false)
	requireAdbcCode(t, err, adbc.StatusNotImplemented)
}

func requireAdbcCode(t *testing.T, err error, code adbc.Status) {
	t.Helper()
	var adbcErr adbc.Error
	require.ErrorAs(t, err, &adbcErr)
	require.Equal(t, code, adbcErr.Code)
}

func typedNullOf(dt *connectpb.DataType) *connectpb.Expression_Literal {
	return &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Null{Null: dt}}
}

func TestTypedNullLiterals(t *testing.T) {
	tzUTC := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	precision := func(p int32) *int32 { return &p }
	for _, tc := range []struct {
		name string
		arr  arrow.Array
		want *connectpb.DataType
	}{
		{"boolean", arrayFromJSON(t, arrow.FixedWidthTypes.Boolean, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Boolean_{Boolean: &connectpb.DataType_Boolean{}}}},
		{"int8", arrayFromJSON(t, arrow.PrimitiveTypes.Int8, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Byte_{Byte: &connectpb.DataType_Byte{}}}},
		{"int16", arrayFromJSON(t, arrow.PrimitiveTypes.Int16, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Short_{Short: &connectpb.DataType_Short{}}}},
		{"int32", arrayFromJSON(t, arrow.PrimitiveTypes.Int32, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Integer_{Integer: &connectpb.DataType_Integer{}}}},
		{"uint64", arrayFromJSON(t, arrow.PrimitiveTypes.Uint64, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Long_{Long: &connectpb.DataType_Long{}}}},
		{"float32", arrayFromJSON(t, arrow.PrimitiveTypes.Float32, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Float_{Float: &connectpb.DataType_Float{}}}},
		{"float64", arrayFromJSON(t, arrow.PrimitiveTypes.Float64, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Double_{Double: &connectpb.DataType_Double{}}}},
		{"string", arrayFromJSON(t, arrow.BinaryTypes.String, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_String_{String_: &connectpb.DataType_String{}}}},
		{"binary", arrayFromJSON(t, arrow.BinaryTypes.Binary, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Binary_{Binary: &connectpb.DataType_Binary{}}}},
		{"date32", arrayFromJSON(t, arrow.PrimitiveTypes.Date32, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Date_{Date: &connectpb.DataType_Date{}}}},
		{"timestamp with zone", arrayFromJSON(t, tzUTC, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Timestamp_{Timestamp: &connectpb.DataType_Timestamp{}}}},
		{"timestamp without zone", arrayFromJSON(t, &arrow.TimestampType{Unit: arrow.Microsecond}, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_TimestampNtz{TimestampNtz: &connectpb.DataType_TimestampNTZ{}}}},
		{"decimal128", arrayFromJSON(t, &arrow.Decimal128Type{Precision: 10, Scale: 2}, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Decimal_{Decimal: &connectpb.DataType_Decimal{Precision: precision(10), Scale: precision(2)}}}},
		{"decimal256", arrayFromJSON(t, &arrow.Decimal256Type{Precision: 40, Scale: 3}, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Decimal_{Decimal: &connectpb.DataType_Decimal{Precision: precision(40), Scale: precision(3)}}}},
		{"time64 micros", arrayFromJSON(t, arrow.FixedWidthTypes.Time64us, `[null]`), &connectpb.DataType{Kind: &connectpb.DataType_Time_{Time: &connectpb.DataType_Time{Precision: precision(6)}}}},
		{"dictionary", dictNullArray(t), &connectpb.DataType{Kind: &connectpb.DataType_String_{String_: &connectpb.DataType_String{}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lit, err := columnToLiteral(tc.arr, 0, false)
			require.NoError(t, err)
			require.True(t, proto.Equal(typedNullOf(tc.want), lit), "got %v, want a null of %v", lit, tc.want)
		})
	}
}

func dictNullArray(t *testing.T) arrow.Array {
	t.Helper()
	bldr := array.NewDictionaryBuilder(memory.DefaultAllocator, &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String})
	defer bldr.Release()
	b := bldr.(*array.BinaryDictionaryBuilder)
	b.AppendNull()
	require.NoError(t, b.AppendString("x"))
	arr := bldr.NewArray()
	t.Cleanup(arr.Release)
	return arr
}

// paramsClient records the arguments of each execution. Each query returns one
// row holding the first argument's long value, so results can be checked.
type paramsClient struct {
	sparkbase.SparkClient

	executions     []sparkbase.QueryContext
	version        string
	versionLookups int
}

func (c *paramsClient) VendorVersion(context.Context, memory.Allocator) (string, error) {
	c.versionLookups++
	return c.version, nil
}

func (c *paramsClient) ExecuteQuery(_ context.Context, q sparkbase.QueryContext) (array.RecordReader, int64, error) {
	c.executions = append(c.executions, q)
	return echoReader(q.PosArgs), -1, nil
}

func (c *paramsClient) ExecuteUpdate(_ context.Context, q sparkbase.QueryContext) (int64, error) {
	c.executions = append(c.executions, q)
	return -1, nil
}

func echoReader(args []*connectpb.Expression_Literal) array.RecordReader {
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	bldr := array.NewInt64Builder(memory.DefaultAllocator)
	defer bldr.Release()
	var v int64
	if len(args) > 0 {
		v = args[0].GetLong()
	}
	bldr.Append(v)
	arr := bldr.NewArray()
	defer arr.Release()
	rec := array.NewRecordBatch(schema, []arrow.Array{arr}, 1)
	defer rec.Release()
	rdr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
	if err != nil {
		panic(err)
	}
	return rdr
}

// readValues returns the v column of every row of rdr.
func readValues(t *testing.T, rdr array.RecordReader) []int64 {
	t.Helper()
	defer rdr.Release()
	var values []int64
	for rdr.Next() {
		col := rdr.RecordBatch().Column(0).(*array.Int64)
		for i := range col.Len() {
			values = append(values, col.Value(i))
		}
	}
	require.NoError(t, rdr.Err())
	return values
}

func int64Batch(t *testing.T, names []string, values ...[]int64) arrow.RecordBatch {
	t.Helper()
	fields := make([]arrow.Field, len(names))
	cols := make([]arrow.Array, len(names))
	for i, name := range names {
		fields[i] = arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Int64, Nullable: true}
		bldr := array.NewInt64Builder(memory.DefaultAllocator)
		bldr.AppendValues(values[i], nil)
		cols[i] = bldr.NewArray()
		bldr.Release()
	}
	rows := int64(len(values[0]))
	rec := array.NewRecordBatch(arrow.NewSchema(fields, nil), cols, rows)
	for _, c := range cols {
		c.Release()
	}
	t.Cleanup(rec.Release)
	return rec
}

func newParamsStatement(t *testing.T, sql string) (*statementImpl, *paramsClient) {
	t.Helper()
	client := &paramsClient{}
	st := &statementImpl{cnxn: &connectionImpl{client: client}}
	require.NoError(t, st.SetSqlQuery(context.Background(), sql))
	return st, client
}

func longLiteral(v int64) *connectpb.Expression_Literal {
	return &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Long{Long: v}}
}

func TestExecuteQueryBindsPositionalParameters(t *testing.T) {
	ctx := context.Background()
	st, client := newParamsStatement(t, "SELECT ?, ?")
	require.NoError(t, st.Bind(ctx, int64Batch(t, []string{"a", "b"}, []int64{7}, []int64{8})))

	_, _, err := st.ExecuteQuery(ctx)
	require.NoError(t, err)
	require.Len(t, client.executions, 1)
	require.Equal(t, "SELECT ?, ?", client.executions[0].Query)
	require.Len(t, client.executions[0].PosArgs, 2)
	require.True(t, proto.Equal(longLiteral(7), client.executions[0].PosArgs[0]))
	require.True(t, proto.Equal(longLiteral(8), client.executions[0].PosArgs[1]))

	// Executing consumes the binding, so a second execution has no arguments.
	require.Nil(t, st.params)
	_, _, err = st.ExecuteQuery(ctx)
	require.NoError(t, err)
	require.Len(t, client.executions, 2)
	require.Empty(t, client.executions[1].PosArgs)
}

func TestExecuteUpdateBindsPositionalParameters(t *testing.T) {
	ctx := context.Background()
	st, client := newParamsStatement(t, "INSERT INTO t VALUES (?)")
	require.NoError(t, st.Bind(ctx, int64Batch(t, []string{"a"}, []int64{5})))

	_, err := st.ExecuteUpdate(ctx)
	require.NoError(t, err)
	require.Len(t, client.executions, 1)
	require.Len(t, client.executions[0].PosArgs, 1)
}

func TestExecuteWithMarkersAndNoBindingKeepsSparkError(t *testing.T) {
	// With no binding, the markers reach Spark unchanged, as before.
	st, client := newParamsStatement(t, "SELECT ?")
	_, _, err := st.ExecuteQuery(context.Background())
	require.NoError(t, err)
	require.Empty(t, client.executions[0].PosArgs)
	require.Equal(t, "SELECT ?", client.executions[0].Query)
}

func TestExecuteRunsOncePerBoundRow(t *testing.T) {
	ctx := context.Background()

	// ExecuteUpdate runs the query once for each row, in order.
	st, client := newParamsStatement(t, "INSERT INTO t VALUES (?)")
	require.NoError(t, st.Bind(ctx, int64Batch(t, []string{"a"}, []int64{5, 6, 7})))
	_, err := st.ExecuteUpdate(ctx)
	require.NoError(t, err)
	require.Len(t, client.executions, 3)
	for i, want := range []int64{5, 6, 7} {
		require.True(t, proto.Equal(longLiteral(want), client.executions[i].PosArgs[0]))
	}

	// ExecuteQuery concatenates the results of the rows, in order.
	st, client = newParamsStatement(t, "SELECT 1 + ?")
	require.NoError(t, st.Bind(ctx, int64Batch(t, []string{"a"}, []int64{4, 5, 6, 7})))
	rdr, _, err := st.ExecuteQuery(ctx)
	require.NoError(t, err)
	require.Len(t, client.executions, 1, "only the first row runs before the reader is read")
	require.Equal(t, []int64{4, 5, 6, 7}, readValues(t, rdr))
	require.Len(t, client.executions, 4)
}

func TestExecuteWithNoBoundRowsIsEmpty(t *testing.T) {
	ctx := context.Background()

	st, client := newParamsStatement(t, "INSERT INTO t VALUES (?)")
	require.NoError(t, st.Bind(ctx, int64Batch(t, []string{"a"}, []int64{})))
	_, err := st.ExecuteUpdate(ctx)
	require.NoError(t, err)
	require.Empty(t, client.executions)

	// A query can't run for a result schema when no row is bound.
	st, client = newParamsStatement(t, "SELECT ?")
	require.NoError(t, st.Bind(ctx, int64Batch(t, []string{"a"}, []int64{})))
	_, _, err = st.ExecuteQuery(ctx)
	requireAdbcCode(t, err, adbc.StatusInvalidArgument)
	require.Empty(t, client.executions)
}

func TestDictionaryColumnsBindAsTheirValues(t *testing.T) {
	ctx := context.Background()
	tzUTC := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	// Each case is a one-value dictionary of the type. Rows 0 and 2 refer to
	// the value, and row 1 is null.
	for _, tc := range []struct {
		name   string
		values arrow.Array
	}{
		{"boolean", arrayFromJSON(t, arrow.FixedWidthTypes.Boolean, `[true]`)},
		{"int8", arrayFromJSON(t, arrow.PrimitiveTypes.Int8, `[-7]`)},
		{"int16", arrayFromJSON(t, arrow.PrimitiveTypes.Int16, `[-300]`)},
		{"int32", arrayFromJSON(t, arrow.PrimitiveTypes.Int32, `[70000]`)},
		{"int64", arrayFromJSON(t, arrow.PrimitiveTypes.Int64, `[9000000000]`)},
		{"uint8", arrayFromJSON(t, arrow.PrimitiveTypes.Uint8, `[255]`)},
		{"uint16", arrayFromJSON(t, arrow.PrimitiveTypes.Uint16, `[65535]`)},
		{"uint32", arrayFromJSON(t, arrow.PrimitiveTypes.Uint32, `[4294967295]`)},
		{"uint64", arrayFromJSON(t, arrow.PrimitiveTypes.Uint64, `[9223372036854775807]`)},
		{"float16", float16Array(t, 1.5)},
		{"float32", arrayFromJSON(t, arrow.PrimitiveTypes.Float32, `[1.5]`)},
		{"float64", arrayFromJSON(t, arrow.PrimitiveTypes.Float64, `[2.25]`)},
		{"string", arrayFromJSON(t, arrow.BinaryTypes.String, `["a+b"]`)},
		{"large string", arrayFromJSON(t, arrow.BinaryTypes.LargeString, `["x"]`)},
		{"string view", stringViewArray(t, "view")},
		{"binary", arrayFromJSON(t, arrow.BinaryTypes.Binary, `["AQI="]`)},
		{"large binary", arrayFromJSON(t, arrow.BinaryTypes.LargeBinary, `["Aw=="]`)},
		{"binary view", binaryViewArray(t, []byte{9})},
		{"fixed size binary", fixedBinaryArray(t, 2, []byte{4, 5})},
		{"date32", arrayFromJSON(t, arrow.PrimitiveTypes.Date32, `[19000]`)},
		{"date64", arrayFromJSON(t, arrow.PrimitiveTypes.Date64, `[172800000]`)},
		{"time32", timeArray(t, arrow.FixedWidthTypes.Time32ms, 1500)},
		{"time64", timeArray(t, arrow.FixedWidthTypes.Time64us, 7)},
		{"timestamp with zone", timestampArray(t, tzUTC, 1_500_000_123_456)},
		{"timestamp without zone", timestampArray(t, &arrow.TimestampType{Unit: arrow.Microsecond}, 42)},
		{"decimal128", arrayFromJSON(t, &arrow.Decimal128Type{Precision: 10, Scale: 2}, `["123.45"]`)},
		{"decimal256", arrayFromJSON(t, &arrow.Decimal256Type{Precision: 40, Scale: 3}, `["-0.125"]`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: tc.values.DataType()}
			indices := arrayFromJSON(t, arrow.PrimitiveTypes.Int8, `[0, null, 0]`)
			dict := array.NewDictionaryArray(dt, indices, tc.values)
			defer dict.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: dt, Nullable: true}}, nil)
			rec := array.NewRecordBatch(schema, []arrow.Array{dict}, 3)
			defer rec.Release()

			st, _ := newParamsStatement(t, "SELECT ?")
			require.NoError(t, st.Bind(ctx, rec))
			rows, err := st.positionalRows(ctx)
			require.NoError(t, err)
			require.Len(t, rows, 3)

			value, err := columnToLiteral(tc.values, 0, false)
			require.NoError(t, err)
			null, err := typedNullLiteral(tc.values.DataType(), false)
			require.NoError(t, err)
			for row, want := range []*connectpb.Expression_Literal{value, null, value} {
				require.Len(t, rows[row], 1)
				require.True(t, proto.Equal(want, rows[row][0]), "row %d: got %v, want %v", row, rows[row][0], want)
			}
		})
	}
}

func TestFailedExecutionConsumesTheBinding(t *testing.T) {
	ctx := context.Background()
	st, client := newParamsStatement(t, "SELECT ?")
	tooBig := arrayFromJSON(t, arrow.PrimitiveTypes.Uint64, `[9223372036854775808]`)
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Uint64, Nullable: true}}, nil)
	rec := array.NewRecordBatch(schema, []arrow.Array{tooBig}, 1)
	defer rec.Release()
	require.NoError(t, st.Bind(ctx, rec))

	_, _, err := st.ExecuteQuery(ctx)
	requireAdbcCode(t, err, adbc.StatusInvalidArgument)
	require.Nil(t, st.params)
	require.Empty(t, client.executions)
}

func TestNewRowsReaderRejectsNoRows(t *testing.T) {
	opened := false
	_, err := newRowsReader(func([]*connectpb.Expression_Literal) (array.RecordReader, error) {
		opened = true
		return nil, nil
	}, nil)
	requireAdbcCode(t, err, adbc.StatusInternal)
	require.False(t, opened)
}

func TestBindStillAcceptsMultipleRowsForIngest(t *testing.T) {
	// Bulk ingest binds whole tables, so Bind must still accept several rows.
	st, _ := newParamsStatement(t, "SELECT 1")
	require.NoError(t, st.Bind(context.Background(), int64Batch(t, []string{"a"}, []int64{1, 2, 3})))
	require.NotNil(t, st.params)
}

func TestExecuteBindsStreamedRow(t *testing.T) {
	ctx := context.Background()
	st, client := newParamsStatement(t, "SELECT ?")
	rec := int64Batch(t, []string{"a"}, []int64{9})
	stream, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
	require.NoError(t, err)
	t.Cleanup(stream.Release)
	require.NoError(t, st.BindStream(ctx, stream))

	_, _, err = st.ExecuteQuery(ctx)
	require.NoError(t, err)
	_, _, err = st.ExecuteQuery(ctx)
	require.NoError(t, err)
	require.Len(t, client.executions, 2)
	require.True(t, proto.Equal(longLiteral(9), client.executions[0].PosArgs[0]))
	require.Empty(t, client.executions[1].PosArgs, "executing consumed the binding")
}

func TestTimeNanosFollowSparkVersion(t *testing.T) {
	for version, want := range map[string]bool{
		"4.3.0":          true,
		"4.3.0 0123abcd": true,
		"4.3.0-SNAPSHOT": true,
		"4.10.1":         true,
		"5.0.0":          true,
		"4.2.1":          false,
		"4.2.1 0123abcd": false,
		"4.0.5":          false,
		"3.5.9":          false,
		"":               false,
		"unknown":        false,
	} {
		require.Equal(t, want, keepsNanosecondTime(version), "version %q", version)
	}

	nanos := timeArray(t, arrow.FixedWidthTypes.Time64ns, 49531123456789)
	lit, err := columnToLiteral(nanos, 0, true)
	require.NoError(t, err)
	require.True(t, proto.Equal(timeLiteral(49531123456789, 9), lit), "got %v", lit)
	lit, err = columnToLiteral(nanos, 0, false)
	require.NoError(t, err)
	require.True(t, proto.Equal(timeLiteral(49531123456000, 6), lit), "got %v", lit)

	nullNanos := arrayFromJSON(t, arrow.FixedWidthTypes.Time64ns, `[null]`)
	lit, err = columnToLiteral(nullNanos, 0, true)
	require.NoError(t, err)
	precision9 := int32(9)
	want := &connectpb.DataType{Kind: &connectpb.DataType_Time_{Time: &connectpb.DataType_Time{Precision: &precision9}}}
	require.True(t, proto.Equal(typedNullOf(want), lit), "got %v", lit)
}

func TestBoundTimeUsesVendorVersion(t *testing.T) {
	ctx := context.Background()
	for version, want := range map[string]*connectpb.Expression_Literal{
		"4.3.0 0123abcd": timeLiteral(49531123456789, 9),
		"4.2.1 0123abcd": timeLiteral(49531123456000, 6),
	} {
		st, client := newParamsStatement(t, "SELECT ?")
		client.version = version
		for range 2 {
			col := timeArray(t, arrow.FixedWidthTypes.Time64ns, 49531123456789)
			schema := arrow.NewSchema([]arrow.Field{{Name: "t", Type: col.DataType()}}, nil)
			rec := array.NewRecordBatch(schema, []arrow.Array{col}, 1)
			t.Cleanup(rec.Release)
			require.NoError(t, st.Bind(ctx, rec))
			rows, err := st.positionalRows(ctx)
			require.NoError(t, err)
			require.True(t, proto.Equal(want, rows[0][0]), "version %q: got %v", version, rows[0][0])
		}
		require.Equal(t, 1, client.versionLookups, "version %q", version)
	}

	st, client := newParamsStatement(t, "SELECT ?")
	require.NoError(t, st.Bind(ctx, int64Batch(t, []string{"a"}, []int64{1})))
	_, err := st.positionalRows(ctx)
	require.NoError(t, err)
	require.Zero(t, client.versionLookups)
}

func timeArray(t *testing.T, dt arrow.DataType, v int64) arrow.Array {
	t.Helper()
	bldr := array.NewBuilder(memory.DefaultAllocator, dt)
	defer bldr.Release()
	switch b := bldr.(type) {
	case *array.Time32Builder:
		b.Append(arrow.Time32(v))
	case *array.Time64Builder:
		b.Append(arrow.Time64(v))
	}
	arr := bldr.NewArray()
	t.Cleanup(arr.Release)
	return arr
}

func timeLiteral(nanos int64, precision int32) *connectpb.Expression_Literal {
	return &connectpb.Expression_Literal{LiteralType: &connectpb.Expression_Literal_Time_{Time: &connectpb.Expression_Literal_Time{
		Nano:      nanos,
		Precision: &precision,
	}}}
}

func fixedBinaryArray(t *testing.T, width int32, value []byte) arrow.Array {
	t.Helper()
	bldr := array.NewFixedSizeBinaryBuilder(memory.DefaultAllocator, &arrow.FixedSizeBinaryType{ByteWidth: int(width)})
	defer bldr.Release()
	bldr.Append(value)
	arr := bldr.NewArray()
	t.Cleanup(arr.Release)
	return arr
}

func stringViewArray(t *testing.T, value string) arrow.Array {
	t.Helper()
	bldr := array.NewStringViewBuilder(memory.DefaultAllocator)
	defer bldr.Release()
	bldr.Append(value)
	arr := bldr.NewArray()
	t.Cleanup(arr.Release)
	return arr
}

func binaryViewArray(t *testing.T, value []byte) arrow.Array {
	t.Helper()
	bldr := array.NewBinaryViewBuilder(memory.DefaultAllocator)
	defer bldr.Release()
	bldr.Append(value)
	arr := bldr.NewArray()
	t.Cleanup(arr.Release)
	return arr
}

func float16Array(t *testing.T, value float32) arrow.Array {
	t.Helper()
	bldr := array.NewFloat16Builder(memory.DefaultAllocator)
	defer bldr.Release()
	bldr.Append(float16.New(value))
	arr := bldr.NewArray()
	t.Cleanup(arr.Release)
	return arr
}

// checkedInt64Batch is a one-column int64 record built with mem, with the given
// JSON rows, each with a "v" field. Its schema has a nullable column, as a bound column does.
func checkedInt64Batch(t *testing.T, mem memory.Allocator, rows string) arrow.RecordBatch {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
	// The caller releases the batch, before its checked allocator is checked.
	return testutil.RecordFromJSON(t, mem, schema, rows)
}

// resultClient answers each execution with the result that result returns for
// the row's first argument. It builds its results with mem.
type resultClient struct {
	sparkbase.SparkClient

	mem    memory.Allocator
	result func(mem memory.Allocator, arg *connectpb.Expression_Literal) array.RecordReader
}

func (c *resultClient) ExecuteQuery(_ context.Context, q sparkbase.QueryContext) (array.RecordReader, int64, error) {
	return c.result(c.mem, q.PosArgs[0]), -1, nil
}

// int64Result returns one row, v: int64. The value is null for a null argument,
// and the field is nullable only then, as Spark marks it.
func int64Result(name string) func(memory.Allocator, *connectpb.Expression_Literal) array.RecordReader {
	return func(mem memory.Allocator, arg *connectpb.Expression_Literal) array.RecordReader {
		bldr := array.NewInt64Builder(mem)
		defer bldr.Release()
		isNull := arg.GetNull() != nil
		if isNull {
			bldr.AppendNull()
		} else {
			bldr.Append(arg.GetLong())
		}
		arr := bldr.NewArray()
		defer arr.Release()
		schema := arrow.NewSchema([]arrow.Field{{Name: name, Type: arrow.PrimitiveTypes.Int64, Nullable: isNull}}, nil)
		rec := array.NewRecordBatch(schema, []arrow.Array{arr}, 1)
		defer rec.Release()
		rdr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
		if err != nil {
			panic(err)
		}
		return rdr
	}
}

// readNullableValues reads the first column of rdr. Each batch's schema must be
// the reader's, and the values are nil for nulls.
func readNullableValues(t *testing.T, rdr array.RecordReader) []*int64 {
	t.Helper()
	var values []*int64
	for rdr.Next() {
		rec := rdr.RecordBatch()
		require.True(t, rec.Schema().Equal(rdr.Schema()), "batch schema %s, reader schema %s", rec.Schema(), rdr.Schema())
		col := rec.Column(0).(*array.Int64)
		for i := range col.Len() {
			if col.IsNull(i) {
				values = append(values, nil)
			} else {
				v := col.Value(i)
				values = append(values, &v)
			}
		}
	}
	require.NoError(t, rdr.Err())
	return values
}

func TestNullParameterOrderKeepsNullableSchema(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		json string
		want []string
	}{
		{"value then null", `[{"v": 42}, {"v": null}]`, []string{"42", "<nil>"}},
		{"null then value", `[{"v": null}, {"v": 42}]`, []string{"<nil>", "42"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			st := &statementImpl{cnxn: &connectionImpl{client: &resultClient{mem: mem, result: int64Result("v")}}}
			require.NoError(t, st.SetSqlQuery(ctx, "SELECT ? AS v"))
			bind := checkedInt64Batch(t, mem, tc.json)
			require.NoError(t, st.Bind(ctx, bind))

			rdr, _, err := st.ExecuteQuery(ctx)
			require.NoError(t, err)
			require.True(t, rdr.Schema().Field(0).Nullable, "the advertised field must be nullable")
			require.Equal(t, "v", rdr.Schema().Field(0).Name)
			var got []string
			for _, v := range readNullableValues(t, rdr) {
				if v == nil {
					got = append(got, "<nil>")
				} else {
					got = append(got, fmt.Sprint(*v))
				}
			}
			require.Equal(t, tc.want, got)
			rdr.Release()
			require.NoError(t, st.Close(ctx))
			bind.Release()
		})
	}
}

func TestLaterRowWithDifferentNameIsRelabelled(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	// Spark names "1 + ?" after its literal, so each row has its own name.
	named := func(mem memory.Allocator, arg *connectpb.Expression_Literal) array.RecordReader {
		return int64Result(fmt.Sprintf("(1 + %d)", arg.GetLong()))(mem, arg)
	}
	st := &statementImpl{cnxn: &connectionImpl{client: &resultClient{mem: mem, result: named}}}
	require.NoError(t, st.SetSqlQuery(ctx, "SELECT 1 + ?"))
	bind := checkedInt64Batch(t, mem, `[{"v": 1}, {"v": 2}, {"v": 3}]`)
	require.NoError(t, st.Bind(ctx, bind))

	rdr, _, err := st.ExecuteQuery(ctx)
	require.NoError(t, err)
	require.Equal(t, "(1 + 1)", rdr.Schema().Field(0).Name, "the advertised name is row 0's")
	values := readNullableValues(t, rdr)
	require.Len(t, values, 3)
	require.Equal(t, int64(1), *values[0])
	require.Equal(t, int64(3), *values[2])
	rdr.Release()
	require.NoError(t, st.Close(ctx))
	bind.Release()
}

func TestLaterRowWithDifferentTypeFails(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	// Row 1 is int64; row 2 is int32, so the query's type depends on the value.
	typeChanges := func(mem memory.Allocator, arg *connectpb.Expression_Literal) array.RecordReader {
		if arg.GetLong() == 2 {
			bldr := array.NewInt32Builder(mem)
			defer bldr.Release()
			bldr.Append(2)
			arr := bldr.NewArray()
			defer arr.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int32}}, nil)
			rec := array.NewRecordBatch(schema, []arrow.Array{arr}, 1)
			defer rec.Release()
			rdr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
			if err != nil {
				panic(err)
			}
			return rdr
		}
		return int64Result("v")(mem, arg)
	}
	st := &statementImpl{cnxn: &connectionImpl{client: &resultClient{mem: mem, result: typeChanges}}}
	require.NoError(t, st.SetSqlQuery(ctx, "SELECT ? AS v"))
	bind := checkedInt64Batch(t, mem, `[{"v": 1}, {"v": 2}]`)
	require.NoError(t, st.Bind(ctx, bind))

	rdr, _, err := st.ExecuteQuery(ctx)
	require.NoError(t, err)
	require.True(t, rdr.Next())
	require.False(t, rdr.Next())
	err = rdr.Err()
	requireAdbcCode(t, err, adbc.StatusInvalidArgument)
	require.Equal(t, "[spark] parameter row 1 gives result columns (v: int32), but row 0 gave (v: int64): "+
		"a query whose result type depends on the bound values can't return one result for several rows; "+
		"execute the rows separately", err.Error()[len("Invalid Argument: "):])
	require.NotContains(t, err.Error(), "\n", "the error is one line")
	rdr.Release()
	require.NoError(t, st.Close(ctx))
	bind.Release()
}

func TestNestedNullabilityChangeFails(t *testing.T) {
	// Row 0's list has non-nullable elements and row 1's are nullable. Nested
	// nullability counts, so the rows can't share one result.
	rowSchema := func(list arrow.DataType) *arrow.Schema {
		return arrow.NewSchema([]arrow.Field{{Name: "v", Type: list}}, nil)
	}
	oneList := func(mem memory.Allocator, list arrow.DataType) arrow.RecordBatch {
		bldr := array.NewBuilder(mem, list).(*array.ListBuilder)
		defer bldr.Release()
		bldr.Append(true)
		bldr.ValueBuilder().(*array.Int64Builder).Append(1)
		arr := bldr.NewArray()
		defer arr.Release()
		return array.NewRecordBatch(rowSchema(list), []arrow.Array{arr}, 1)
	}
	nonNull := arrow.ListOfNonNullable(arrow.PrimitiveTypes.Int64)
	nullable := arrow.ListOf(arrow.PrimitiveTypes.Int64)

	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	rows := 0
	client := &resultClient{mem: mem, result: func(mem memory.Allocator, arg *connectpb.Expression_Literal) array.RecordReader {
		rows++
		list := nonNull
		if rows > 1 {
			list = nullable
		}
		rec := oneList(mem, list)
		defer rec.Release()
		rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
		if err != nil {
			panic(err)
		}
		return rdr
	}}
	st := &statementImpl{cnxn: &connectionImpl{client: client}}
	require.NoError(t, st.SetSqlQuery(context.Background(), "SELECT ? AS v"))
	bind := checkedInt64Batch(t, mem, `[{"v": 1}, {"v": 2}]`)
	require.NoError(t, st.Bind(context.Background(), bind))

	rdr, _, err := st.ExecuteQuery(context.Background())
	require.NoError(t, err)
	require.True(t, rdr.Next())
	require.False(t, rdr.Next())
	requireAdbcCode(t, rdr.Err(), adbc.StatusInvalidArgument)
	rdr.Release()
	require.NoError(t, st.Close(context.Background()))
	bind.Release()
}

func TestLaterRowsDontReachTheConnectionsClient(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	st := &statementImpl{cnxn: &connectionImpl{client: &resultClient{mem: mem, result: int64Result("v")}}}
	require.NoError(t, st.SetSqlQuery(ctx, "SELECT ? AS v"))
	bind := checkedInt64Batch(t, mem, `[{"v": 1}, {"v": 2}, {"v": 3}]`)
	require.NoError(t, st.Bind(ctx, bind))

	rdr, _, err := st.ExecuteQuery(ctx)
	require.NoError(t, err)
	// Close clears the connection's client while rows 1 and 2 are unread.
	st.cnxn.client = nil
	var values []*int64
	require.NotPanics(t, func() { values = readNullableValues(t, rdr) })
	require.Len(t, values, 3)
	rdr.Release()
	require.NoError(t, st.Close(ctx))
	bind.Release()
}

func TestTimestampToMicros(t *testing.T) {
	for _, tc := range []struct {
		name string
		v    int64
		unit arrow.TimeUnit
		want int64
	}{
		{"max seconds", math.MaxInt64 / 1_000_000, arrow.Second, math.MaxInt64 / 1_000_000 * 1_000_000},
		{"min seconds", math.MinInt64 / 1_000_000, arrow.Second, math.MinInt64 / 1_000_000 * 1_000_000},
		{"max millis", math.MaxInt64 / 1_000, arrow.Millisecond, math.MaxInt64 / 1_000 * 1_000},
		{"min millis", math.MinInt64 / 1_000, arrow.Millisecond, math.MinInt64 / 1_000 * 1_000},
		{"min nanos", math.MinInt64, arrow.Nanosecond, math.MinInt64 / 1_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := timestampToMicros(tc.v, tc.unit)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	for _, tc := range []struct {
		name string
		v    int64
		unit arrow.TimeUnit
	}{
		{"seconds above max", math.MaxInt64/1_000_000 + 1, arrow.Second},
		{"seconds below min", math.MinInt64/1_000_000 - 1, arrow.Second},
		{"millis above max", math.MaxInt64/1_000 + 1, arrow.Millisecond},
		{"millis below min", math.MinInt64/1_000 - 1, arrow.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := timestampToMicros(tc.v, tc.unit)
			requireAdbcCode(t, err, adbc.StatusInvalidArgument)
		})
	}

	// The error surfaces when binding a column.
	_, err := columnToLiteral(timestampArray(t, &arrow.TimestampType{Unit: arrow.Second}, math.MaxInt64), 0, false)
	requireAdbcCode(t, err, adbc.StatusInvalidArgument)
}
