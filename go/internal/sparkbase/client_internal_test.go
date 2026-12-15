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

package sparkbase

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

// brokenStreamClient answers every query with the given number of one-row
// batches, and then fails the stream with err, as a dropped connection does.
type brokenStreamClient struct {
	SparkClient

	batches int
	err     error
}

func (c brokenStreamClient) ExecuteQuery(_ context.Context, q QueryContext) (array.RecordReader, int64, error) {
	// DESCRIBE TABLE reads both columns; the other queries read the first.
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "col_name", Type: arrow.BinaryTypes.String},
		{Name: "data_type", Type: arrow.BinaryTypes.String},
	}, nil)
	return array.ReaderFromIter(schema, func(yield func(arrow.RecordBatch, error) bool) {
		for range c.batches {
			b := array.NewRecordBuilder(q.Mem, schema)
			b.Field(0).(*array.StringBuilder).Append("a")
			b.Field(1).(*array.StringBuilder).Append("int")
			batch := b.NewRecordBatch()
			b.Release()
			if !yield(batch, nil) {
				return
			}
		}
		yield(nil, c.err)
	}), -1, nil
}

func TestMetadataQueriesReturnStreamErrors(t *testing.T) {
	ctx := context.Background()
	streamErr := errors.New("connection reset")
	for _, tc := range []struct {
		name    string
		batches int
		call    func(SparkClient) (any, error)
	}{
		{"catalogs", 1, func(c SparkClient) (any, error) { return DefaultGetCatalogsImpl(c, ctx, nil) }},
		{"schemas", 1, func(c SparkClient) (any, error) { return DefaultGetDBSchemasForCatalogImpl(c, ctx, "c", nil) }},
		{"columns", 1, func(c SparkClient) (any, error) { return describeRelation(c, ctx, "t") }},
		// A single-row query reads only the first batch.
		{"current catalog", 0, func(c SparkClient) (any, error) { return DefaultCurrentCatalogImpl(c, ctx, memory.DefaultAllocator) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := tc.call(brokenStreamClient{batches: tc.batches, err: streamErr})
			require.ErrorIs(t, err, streamErr)
			require.Empty(t, result)
		})
	}
}

type tableListingClient struct {
	SparkClient

	queries       []string
	failures      []error
	streamFailure bool
}

func (c *tableListingClient) ExecuteQuery(_ context.Context, q QueryContext) (array.RecordReader, int64, error) {
	i := len(c.queries)
	c.queries = append(c.queries, q.Query)
	var err error
	if i < len(c.failures) {
		err = c.failures[i]
		if !c.streamFailure {
			return nil, -1, err
		}
	}
	extended := strings.HasPrefix(q.Query, "SHOW TABLE EXTENDED")
	fields := []arrow.Field{{Name: "tableName", Type: arrow.BinaryTypes.String}}
	if extended {
		fields = append(fields, arrow.Field{Name: "information", Type: arrow.BinaryTypes.String})
	}
	schema := arrow.NewSchema(fields, nil)
	return array.ReaderFromIter(schema, func(yield func(arrow.RecordBatch, error) bool) {
		b := array.NewRecordBuilder(q.Mem, schema)
		defer b.Release()
		b.Field(0).(*array.StringBuilder).Append("target")
		if extended {
			b.Field(1).(*array.StringBuilder).Append("Type: MANAGED")
		}
		if yield(b.NewRecordBatch(), nil) && err != nil {
			yield(nil, err)
		}
	}), -1, nil
}

func TestListTablesExtendedRetry(t *testing.T) {
	missing := adbc.Error{Code: adbc.StatusNotFound, SqlState: [5]byte{'4', '2', 'P', '0', '1'}}
	other := adbc.Error{Code: adbc.StatusNotFound, SqlState: [5]byte{'4', '2', '7', '0', '4'}}
	v2 := errors.New(v2ShowTableExtendedMsg)
	const extended = "SHOW TABLE EXTENDED IN `c`.`s` LIKE 'tar*'"
	const fallback = "SHOW TABLES IN `c`.`s` LIKE 'tar*'"
	for _, tc := range []struct {
		name     string
		failures []error
		stream   bool
		queries  []string
		wantType string
		wantErr  error
	}{
		{"retry", []error{missing}, false, []string{extended, extended}, "MANAGED", nil},
		{"partial stream", []error{missing}, true, []string{extended, extended}, "MANAGED", nil},
		{"fallback", []error{missing, missing}, false, []string{extended, extended, fallback}, "TABLE", nil},
		{"retry error", []error{missing, other}, false, []string{extended, extended}, "", other},
		{"v2", []error{v2}, false, []string{extended, fallback}, "TABLE", nil},
		{"v2 on retry", []error{missing, v2}, false, []string{extended, extended, fallback}, "TABLE", nil},
		{"fallback error", []error{missing, missing, missing}, false, []string{extended, extended, fallback}, "", missing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &tableListingClient{failures: tc.failures, streamFailure: tc.stream}
			tables, err := listTablesExtended(c, t.Context(), "c", "s", new("tar%"))
			require.Equal(t, tc.queries, c.queries)
			if tc.wantErr != nil {
				require.Equal(t, tc.wantErr, err)
				require.Empty(t, tables)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []listedTable{{name: "target", tableType: tc.wantType}}, tables)
		})
	}
}
