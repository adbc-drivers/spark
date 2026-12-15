// Copyright (c) 2025-2026 ADBC Drivers Contributors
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
	"strings"
	"sync"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/adbc-drivers/spark/go/internal/sparkbase"
	"github.com/adbc-drivers/spark/go/sparkutil"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

type connectionImpl struct {
	driverbase.ConnectionImplBase

	client         sparkbase.SparkClient
	s3BaseEndpoint string
	s3UsePathStyle bool

	// vendorVersion caches the server version that GetInfo reports, once a
	// lookup succeeds.
	vendorVersionMu sync.Mutex
	vendorVersion   string
}

func (c *connectionImpl) Init(client sparkbase.SparkClient) error {
	c.client = client
	return nil
}

func (c *connectionImpl) Close(ctx context.Context) error {
	if c.client == nil {
		return c.ErrorHelper.Errorf(adbc.StatusInvalidState, "connection not initialized or already closed")
	}

	// The connection is closed even when the client reports an error. Keeping
	// the client would let later calls reach a client that's already released.
	if err := c.client.Close(ctx); err != nil {
		// Prefer to log/warn so that connection object can be closed
		c.Logger.WarnContext(ctx, "error closing spark client", "err", err)
	}
	c.client = nil
	return nil
}

// getVendorVersion returns the server version that GetInfo reports. The first
// successful lookup is kept for the connection.
func (c *connectionImpl) getVendorVersion(ctx context.Context) (string, error) {
	c.vendorVersionMu.Lock()
	defer c.vendorVersionMu.Unlock()
	if c.vendorVersion == "" {
		version, err := c.client.VendorVersion(ctx, c.Alloc)
		if err != nil {
			return "", err
		}
		c.vendorVersion = version
	}
	return c.vendorVersion, nil
}

func (c *connectionImpl) PrepareDriverInfo(ctx context.Context, infoCodes []adbc.InfoCode) error {
	if c.client == nil {
		return errConnectionClosed
	}
	backendName := c.client.BackendName()
	if version, err := c.getVendorVersion(ctx); err == nil && version != "" {
		fullVersion := fmt.Sprintf("%s (%s)", version, backendName)
		if err := c.DriverInfo.RegisterInfoCode(adbc.InfoVendorVersion, fullVersion); err != nil {
			return err
		}
	}
	if err := c.DriverInfo.RegisterInfoCode(adbc.InfoVendorSql, true); err != nil {
		return err
	}
	return c.DriverInfo.RegisterInfoCode(adbc.InfoVendorSubstrait, false)
}

func (c *connectionImpl) ListTableTypes(ctx context.Context) ([]string, error) {
	if c.client == nil {
		return nil, errConnectionClosed
	}
	return []string{
		sparkbase.TableTypeTable,
		sparkbase.TableTypeView,
		"FOREIGN",
		"MANAGED",
		"STREAMING_TABLE",
		"MATERIALIZED_VIEW",
		"EXTERNAL",
		"MANAGED_SHALLOW_CLONE",
		"EXTERNAL_SHALLOW_CLONE",
	}, nil
}

func (c *connectionImpl) GetCurrentCatalog(ctx context.Context) (string, error) {
	if c.client == nil {
		return "", errConnectionClosed
	}
	return c.client.CurrentCatalog(ctx, c.Alloc)
}

func (c *connectionImpl) GetCurrentDbSchema(ctx context.Context) (string, error) {
	if c.client == nil {
		return "", errConnectionClosed
	}
	return c.client.CurrentSchema(ctx, c.Alloc)
}

func (c *connectionImpl) SetCurrentCatalog(ctx context.Context, value string) error {
	if c.client == nil {
		return errConnectionClosed
	}
	return c.client.SetCurrentCatalog(ctx, c.Alloc, value)
}

func (c *connectionImpl) SetCurrentDbSchema(ctx context.Context, value string) error {
	if c.client == nil {
		return errConnectionClosed
	}
	return c.client.SetCurrentSchema(ctx, c.Alloc, value)
}

func (c *connectionImpl) SetAutocommit(ctx context.Context, enabled bool) error {
	if enabled {
		return nil
	}
	return adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  "[spark] Cannot disable autocommit",
	}
}

func (c *connectionImpl) GetTableSchema(ctx context.Context, catalog *string, dbSchema *string, tableName string) (*arrow.Schema, error) {
	if c.client == nil {
		return nil, errConnectionClosed
	}
	parts := make([]string, 0, 3)
	if catalog != nil && *catalog != "" {
		parts = append(parts, sparkbase.QuoteIdentifier(*catalog))
	}
	if dbSchema != nil && *dbSchema != "" {
		parts = append(parts, sparkbase.QuoteIdentifier(*dbSchema))
	}
	parts = append(parts, sparkbase.QuoteIdentifier(tableName))

	query := fmt.Sprintf("SELECT * FROM %s LIMIT 0", strings.Join(parts, "."))
	rdr, _, err := c.client.ExecuteQuery(ctx, sparkbase.QueryContext{
		Mem:   c.Alloc,
		Log:   c.Logger,
		Query: query,
	})
	if err != nil {
		return nil, err
	}
	defer rdr.Release()

	return rdr.Schema(), nil
}

func (c *connectionImpl) Commit(ctx context.Context) error {
	return adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  "[spark] Transactions not supported",
	}
}

func (c *connectionImpl) Rollback(ctx context.Context) error {
	return adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  "[spark] Transactions not supported",
	}
}

func (c *connectionImpl) NewStatement(ctx context.Context) (adbc.StatementWithContext, error) {
	if c.client == nil {
		return nil, errConnectionClosed
	}
	return driverbase.NewStatement(&statementImpl{
		StatementImplBase: driverbase.NewStatementImplBase(&c.ConnectionImplBase, c.ErrorHelper),
		cnxn:              c,
		action: ActionState{
			supported: supportedActions,
			eh:        c.ErrorHelper,
		},
		ingest: bulkIngestOptions{
			BulkIngestOptions: driverbase.NewBulkIngestOptions(),
			s3BaseEndpoint:    c.s3BaseEndpoint,
			s3UsePathStyle:    c.s3UsePathStyle,
		},
	}), nil
}

func (c *connectionImpl) ReadPartition(ctx context.Context, serializedPartition []byte) (array.RecordReader, error) {
	return nil, adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  "[spark] ReadPartition not supported",
	}
}

func (c *connectionImpl) SetOption(ctx context.Context, key, value string) error {
	if name, ok := strings.CutPrefix(key, sparkutil.OptionConnectCallHeaderPrefix); ok {
		if client, ok := c.client.(sparkbase.CallHeaderClient); ok {
			return client.SetCallHeader(name, value)
		}
		return adbc.Error{Code: adbc.StatusNotImplemented, Msg: "[spark] call headers require Spark Connect"}
	}
	return c.ConnectionImplBase.SetOption(ctx, key, value)
}

func (c *connectionImpl) GetOption(ctx context.Context, key string) (string, error) {
	if name, ok := strings.CutPrefix(key, sparkutil.OptionConnectCallHeaderPrefix); ok {
		if client, ok := c.client.(sparkbase.CallHeaderClient); ok {
			return client.GetCallHeader(name)
		}
		return "", adbc.Error{Code: adbc.StatusNotImplemented, Msg: "[spark] call headers require Spark Connect"}
	}
	if c.client == nil {
		return "", errConnectionClosed
	}
	if val, ok, err := c.client.GetOption(ctx, key); err != nil {
		return "", err
	} else if ok {
		return val, nil
	}
	return c.ConnectionImplBase.GetOption(ctx, key)
}

func (c *connectionImpl) GetOptionInt(ctx context.Context, key string) (int64, error) {
	if c.client == nil {
		return 0, errConnectionClosed
	}
	if val, ok, err := c.client.GetOptionInt(ctx, key); err != nil {
		return 0, err
	} else if ok {
		return val, nil
	}
	return c.ConnectionImplBase.GetOptionInt(ctx, key)
}
