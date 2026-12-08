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

package connectimpl

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	proto "github.com/adbc-drivers/spark/go/internal/generated"
	"github.com/adbc-drivers/spark/go/internal/sparkbase"
	"github.com/adbc-drivers/spark/go/sparkutil"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	pb "google.golang.org/protobuf/proto"
)

type AuthType uint8

const (
	AuthTypeNone AuthType = iota
	AuthTypeToken
)

type ConnectionOpts struct {
	CallHeaders metadata.MD
	// Host is "hostname" or "hostname:port".
	Host string

	AuthType AuthType // not used
	Username string
	// Token is the OAuth2 bearer token used when AuthType is AuthTypeToken.
	Token string

	// UserAgent, when set, is appended to the client type reported to the server.
	UserAgent string

	Tls                       bool
	ValidateServerCertificate bool
	AwsProxyAuth              string
	SessionID                 string
	ReleaseSession            bool
}

const (
	defaultPort = 15002
	// gRPC's default limit is 4 MiB, but Spark writes at least one row per
	// Arrow batch, so a single wide row can exceed it. PySpark and the Scala
	// client use 128 MiB.
	maxRecvMsgSize = 128 * 1024 * 1024
	// releaseSessionTimeout bounds Close so an unresponsive server can't hang it.
	releaseSessionTimeout = 5 * time.Second
	// interruptTimeout bounds the Interrupt sent when a reader is released early.
	interruptTimeout = 5 * time.Second
)

type ConnectClient struct {
	sparkbase.CallHeaders

	conn           *grpc.ClientConn
	service        proto.SparkConnectServiceClient
	sessionID      string
	userContext    *proto.UserContext
	clientType     string
	headers        metadata.MD
	releaseSession bool

	// sparkVersion caches the server's Spark version once a lookup succeeds.
	sparkVersionMu sync.Mutex
	sparkVersion   string
}

func (c *ConnectClient) BackendName() string {
	return "Spark Connect"
}

// NewClient creates a SparkClient backed by a Spark Connect gRPC session.
func NewClient(ctx context.Context, opts ConnectionOpts, sessionConfig map[string]string) (sparkbase.SparkClient, error) {
	c, err := newConnectClient(opts)
	if err != nil {
		return nil, err
	}
	for name, values := range opts.CallHeaders {
		for _, value := range values {
			if err := c.SetCallHeader(name, value); err != nil {
				_ = c.Close(ctx)
				return nil, err
			}
		}
	}
	for k, v := range sessionConfig {
		if err := c.setConfig(ctx, k, v); err != nil {
			_ = c.Close(ctx)
			return nil, sparkbase.ErrToAdbcErr(adbc.StatusIO, err, "set Spark config %s", k)
		}
	}
	return c, nil
}

func newConnectClient(opts ConnectionOpts) (*ConnectClient, error) {
	host, port, err := splitHostPort(opts.Host)
	if err != nil {
		return nil, err
	}

	dialOpts := []grpc.DialOption{
		grpc.WithAuthority(host),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxRecvMsgSize)),
	}
	if opts.Tls {
		tlsConfig := &tls.Config{InsecureSkipVerify: !opts.ValidateServerCertificate}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	if opts.Token != "" {
		dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(bearerToken{token: opts.Token, requireTLS: opts.Tls}))
	}

	conn, err := grpc.NewClient(net.JoinHostPort(host, strconv.Itoa(port)), dialOpts...)
	if err != nil {
		return nil, sparkbase.ErrToAdbcErr(adbc.StatusInvalidArgument, err, "build Spark Connect channel")
	}

	sessionID := opts.SessionID
	if sessionID == "" {
		sessionID = uuid.New().String()
	}
	headers := metadata.MD{}
	if opts.AwsProxyAuth != "" {
		headers.Set("x-aws-proxy-auth", opts.AwsProxyAuth)
	}
	return &ConnectClient{
		conn:           conn,
		service:        proto.NewSparkConnectServiceClient(conn),
		sessionID:      sessionID,
		userContext:    &proto.UserContext{UserId: userID(opts.Username)},
		clientType:     clientType(opts.UserAgent),
		headers:        headers,
		releaseSession: opts.ReleaseSession,
	}, nil
}

// splitHostPort splits "host" or "host:port". As in spark-connect-go, a
// missing or zero port means the default port.
func splitHostPort(hostPort string) (string, int, error) {
	host, port := hostPort, ""
	if strings.Contains(hostPort, ":") {
		var err error
		if host, port, err = net.SplitHostPort(hostPort); err != nil {
			return "", 0, sparkbase.ErrToAdbcErr(adbc.StatusInvalidArgument, err, "parse Spark Connect host")
		}
	}
	if host == "" {
		return "", 0, sparkbase.ErrToAdbcErr(adbc.StatusInvalidArgument, errors.New("missing hostname"), "parse Spark Connect host")
	}
	portValue := 0
	if port != "" {
		var err error
		if portValue, err = strconv.Atoi(port); err != nil {
			return "", 0, sparkbase.ErrToAdbcErr(adbc.StatusInvalidArgument, err, "parse Spark Connect port")
		}
	}
	if portValue < 0 || portValue > 65535 {
		return "", 0, sparkbase.ErrToAdbcErr(adbc.StatusInvalidArgument, fmt.Errorf("port %d is out of range", portValue), "parse Spark Connect port")
	}
	if portValue == 0 {
		portValue = defaultPort
	}
	return host, portValue, nil
}

// bearerToken sends a token on every RPC. gRPC refuses to send it over a
// connection without transport security unless explicitly configured otherwise.
type bearerToken struct {
	token      string
	requireTLS bool
}

func (t bearerToken) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + t.token}, nil
}

func (t bearerToken) RequireTransportSecurity() bool { return t.requireTLS }

// userID defaults to $USER, as spark-connect-go did. Spark scopes server
// sessions by user and session ID.
func userID(username string) string {
	if username != "" {
		return username
	}
	if user := os.Getenv("USER"); user != "" {
		return user
	}
	return "na"
}

// clientType identifies the driver, with spark-connect-go's os/go suffix,
// followed by userAgent if it is set.
func clientType(userAgent string) string {
	s := fmt.Sprintf("adbc-driver-spark os/%s go/%s driver/%s", runtime.GOOS, runtime.Version(), driverbase.DriverVersion())
	if userAgent != "" {
		s += " " + userAgent
	}
	return s
}

func (c *ConnectClient) outgoing(ctx context.Context) context.Context {
	existing, _ := metadata.FromOutgoingContext(ctx)
	return metadata.NewOutgoingContext(ctx, metadata.Join(existing, c.headers, c.Snapshot()))
}

func (c *ConnectClient) setConfig(ctx context.Context, key, value string) error {
	_, err := c.service.Config(c.outgoing(ctx), &proto.ConfigRequest{
		SessionId:   c.sessionID,
		UserContext: c.userContext,
		ClientType:  &c.clientType,
		Operation: &proto.ConfigRequest_Operation{
			OpType: &proto.ConfigRequest_Operation_Set{
				Set: &proto.ConfigRequest_Set{
					Pairs: []*proto.KeyValue{{Key: key, Value: &value}},
				},
			},
		},
	})
	if err != nil {
		return NewSparkError(err)
	}
	return nil
}

func (c *ConnectClient) Close(ctx context.Context) error {
	if c.conn == nil {
		return nil
	}
	var releaseErr error
	if c.releaseSession {
		releaseCtx, cancel := context.WithTimeout(c.outgoing(ctx), releaseSessionTimeout)
		_, releaseErr = c.service.ReleaseSession(releaseCtx, &proto.ReleaseSessionRequest{
			SessionId:   c.sessionID,
			UserContext: c.userContext,
			ClientType:  &c.clientType,
		})
		cancel()
	}
	closeErr := c.conn.Close()
	c.conn = nil
	if releaseErr != nil {
		return sparkbase.ErrToAdbcErr(adbc.StatusIO, NewSparkError(releaseErr), "close Spark Connect session")
	}
	if closeErr != nil {
		return sparkbase.ErrToAdbcErr(adbc.StatusIO, closeErr, "close Spark Connect channel")
	}
	return nil
}

func (c *ConnectClient) ExecutePlanRaw(ctx context.Context, request *proto.ExecutePlanRequest) (context.Context, string, context.CancelFunc, proto.SparkConnectService_ExecutePlanClient, error) {
	request = pb.Clone(request).(*proto.ExecutePlanRequest)
	operationID := request.GetOperationId()
	if operationID == "" {
		operationID = uuid.New().String()
	}
	request.ClientObservedServerSideSessionId = nil
	// The stream outlives this call; the reader cancels it on Release.
	streamCtx, cancel := context.WithCancel(c.outgoing(ctx))
	request.SessionId = c.sessionID
	request.UserContext = c.userContext
	request.OperationId = &operationID
	stream, err := c.service.ExecutePlan(streamCtx, request)
	if err != nil {
		cancel()
		return nil, "", cancel, nil, NewSparkError(err)
	}
	return streamCtx, operationID, cancel, stream, nil
}

func (c *ConnectClient) executePlan(ctx context.Context, q sparkbase.QueryContext, plan *proto.Plan) (*resultReader, error) {
	streamCtx, operationID, cancel, stream, err := c.ExecutePlanRaw(ctx, &proto.ExecutePlanRequest{
		ClientType: &c.clientType,
		Plan:       plan,
	})
	if err != nil {
		return nil, err
	}
	interrupt := func() { c.interruptOperation(operationID) }
	return newResultReader(streamCtx, stream, cancel, interrupt, q.Mem)
}

// executeSQL runs a query as a single ExecutePlan with a SQL relation root.
func (c *ConnectClient) executeSQL(ctx context.Context, q sparkbase.QueryContext) (*resultReader, error) {
	plan := &proto.Plan{OpType: &proto.Plan_Root{Root: &proto.Relation{
		RelType: &proto.Relation_Sql{Sql: &proto.SQL{
			Query: q.Query,
			// pos_args is deprecated since Spark 4.0 in favor of pos_arguments,
			// but Spark 3.5 Connect servers only understand pos_args, and only
			// literals are bound.
			PosArgs: q.PosArgs, //nolint:staticcheck
		}},
	}}}
	return c.executePlan(ctx, q, plan)
}

// interruptOperation stops an operation whose results are no longer wanted.
// Cancelling the RPC alone leaves the job running on the server.
func (c *ConnectClient) interruptOperation(operationID string) {
	ctx, cancel := context.WithTimeout(c.outgoing(context.Background()), interruptTimeout)
	defer cancel()
	_, _ = c.service.Interrupt(ctx, &proto.InterruptRequest{
		SessionId:     c.sessionID,
		UserContext:   c.userContext,
		ClientType:    &c.clientType,
		InterruptType: proto.InterruptRequest_INTERRUPT_TYPE_OPERATION_ID,
		Interrupt:     &proto.InterruptRequest_OperationId{OperationId: operationID},
	})
}

func (c *ConnectClient) ExecuteQuery(ctx context.Context, q sparkbase.QueryContext) (array.RecordReader, int64, error) {
	rdr, err := c.executeSQL(ctx, q)
	if err != nil {
		return nil, -1, sparkbase.ErrToAdbcErr(adbc.StatusIO, err, "execute query")
	}
	// Rows are streamed, so the count isn't known up front.
	return rdr, -1, nil
}

func (c *ConnectClient) ExecuteUpdate(ctx context.Context, q sparkbase.QueryContext) (int64, error) {
	rdr, err := c.executeSQL(ctx, q)
	if err != nil {
		return -1, sparkbase.ErrToAdbcErr(adbc.StatusIO, err, "execute update")
	}
	defer rdr.Release()
	for rdr.Next() {
	}
	// Spark Connect does not surface a modified-row count.
	return -1, rdr.Err()
}

func (c *ConnectClient) ExecuteLogicalPlan(ctx context.Context, q sparkbase.QueryContext, plan *proto.Plan) (array.RecordReader, error) {
	rdr, err := c.executePlan(ctx, q, plan)
	if err != nil {
		return nil, sparkbase.ErrToAdbcErr(adbc.StatusIO, err, "execute logical plan")
	}
	return rdr, nil
}

func (c *ConnectClient) VendorVersion(ctx context.Context, mem memory.Allocator) (string, error) {
	return sparkbase.DefaultVendorVersionImpl(c, ctx, mem)
}

func (c *ConnectClient) CurrentCatalog(ctx context.Context, mem memory.Allocator) (string, error) {
	return sparkbase.DefaultCurrentCatalogImpl(c, ctx, mem)
}

func (c *ConnectClient) SetCurrentCatalog(ctx context.Context, mem memory.Allocator, catalog string) error {
	return sparkbase.DefaultSetCurrentCatalogImpl(c, ctx, mem, catalog)
}

func (c *ConnectClient) CurrentSchema(ctx context.Context, mem memory.Allocator) (string, error) {
	return sparkbase.DefaultCurrentSchemaImpl(c, ctx, mem)
}

func (c *ConnectClient) SetCurrentSchema(ctx context.Context, mem memory.Allocator, schema string) error {
	return sparkbase.DefaultSetCurrentSchemaImpl(c, ctx, mem, schema)
}

func (c *ConnectClient) GetCatalogs(ctx context.Context, catalogFilter *string) ([]string, error) {
	return sparkbase.DefaultGetCatalogsImpl(c, ctx, catalogFilter)
}

func (c *ConnectClient) GetDBSchemasForCatalog(ctx context.Context, catalog string, schemaFilter *string) ([]string, error) {
	return sparkbase.DefaultGetDBSchemasForCatalogImpl(c, ctx, catalog, schemaFilter)
}

func (c *ConnectClient) GetTablesForDBSchema(ctx context.Context, catalog string, schema string, tableFilter *string, columnFilter *string, tableTypes []string, includeColumns bool) ([]driverbase.TableInfo, error) {
	return sparkbase.DefaultGetTablesForDBSchemaImpl(c, ctx, catalog, schema, tableFilter, columnFilter, tableTypes, includeColumns)
}

func (c *ConnectClient) GetOption(_ context.Context, key string) (string, bool, error) {
	switch key {
	case sparkutil.OptionConnectSessionId:
		return c.sessionID, true, nil
	default:
		return "", false, nil
	}
}

func (c *ConnectClient) GetOptionInt(_ context.Context, _ string) (int64, bool, error) {
	return 0, false, nil
}

var _ sparkbase.SparkClient = (*ConnectClient)(nil)

func (c *ConnectClient) InterruptOperation(id string) { c.interruptOperation(id) }

// UnaryRaw relays protocol content with connection-owned identity.
func (c *ConnectClient) UnaryRaw(ctx context.Context, message pb.Message) (pb.Message, error) {
	request := pb.Clone(message)
	var response pb.Message
	var err error
	switch r := request.(type) {
	case *proto.AnalyzePlanRequest:
		r.SessionId = c.sessionID
		r.UserContext = c.userContext
		r.ClientObservedServerSideSessionId = nil
		response, err = c.service.AnalyzePlan(c.outgoing(ctx), r)
	case *proto.ConfigRequest:
		r.SessionId = c.sessionID
		r.UserContext = c.userContext
		r.ClientObservedServerSideSessionId = nil
		response, err = c.service.Config(c.outgoing(ctx), r)
	case *proto.ArtifactStatusesRequest:
		r.SessionId = c.sessionID
		r.UserContext = c.userContext
		r.ClientObservedServerSideSessionId = nil
		response, err = c.service.ArtifactStatus(c.outgoing(ctx), r)
	case *proto.InterruptRequest:
		r.SessionId = c.sessionID
		r.UserContext = c.userContext
		r.ClientObservedServerSideSessionId = nil
		response, err = c.service.Interrupt(c.outgoing(ctx), r)
	}
	if err != nil {
		return nil, NewSparkError(err)
	}
	return response, nil
}

// SparkVersion returns the server's Spark version. The first successful call
// runs an AnalyzePlan through UnaryRaw and caches the answer for the connection.
// A failed call isn't cached, so a later call tries again.
func (c *ConnectClient) SparkVersion(ctx context.Context) (string, error) {
	c.sparkVersionMu.Lock()
	defer c.sparkVersionMu.Unlock()
	if c.sparkVersion != "" {
		return c.sparkVersion, nil
	}
	response, err := c.UnaryRaw(ctx, &proto.AnalyzePlanRequest{
		ClientType: &c.clientType,
		Analyze: &proto.AnalyzePlanRequest_SparkVersion_{
			SparkVersion: &proto.AnalyzePlanRequest_SparkVersion{},
		},
	})
	if err != nil {
		return "", sparkbase.ErrToAdbcErr(adbc.StatusIO, err, "look up Spark version")
	}
	version := response.(*proto.AnalyzePlanResponse).GetSparkVersion().GetVersion()
	if version == "" {
		return "", adbc.Error{Msg: "[spark] the server reported an empty Spark version", Code: adbc.StatusIO}
	}
	c.sparkVersion = version
	return version, nil
}

// AddArtifactsRaw uploads requests once using connection-owned identity.
func (c *ConnectClient) AddArtifactsRaw(ctx context.Context, next func() (*proto.AddArtifactsRequest, error)) (*proto.AddArtifactsResponse, error) {
	request, err := next()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(c.outgoing(ctx))
	defer cancel()
	stream, err := c.service.AddArtifacts(ctx)
	if err != nil {
		return nil, NewSparkError(err)
	}
	for {
		request.SessionId = c.sessionID
		request.UserContext = c.userContext
		request.ClientObservedServerSideSessionId = nil
		if err := stream.Send(request); err != nil {
			if err == io.EOF {
				_, err = stream.CloseAndRecv()
				if err != nil {
					return nil, NewSparkError(err)
				}
				return nil, io.ErrUnexpectedEOF
			}
			return nil, NewSparkError(err)
		}
		request, err = next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	response, err := stream.CloseAndRecv()
	if err != nil {
		return nil, NewSparkError(err)
	}
	return response, nil
}
