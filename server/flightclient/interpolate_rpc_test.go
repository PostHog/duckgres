package flightclient

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	pb "github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/posthog/duckgres/server/sqlcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// countingFlightServer counts every RPC that could execute a statement on a
// worker. GetFlightInfo answers with an empty result; DoPut fails (the
// counter is what matters).
type countingFlightServer struct {
	pb.UnimplementedFlightServiceServer
	getFlightInfo atomic.Int64
	doPut         atomic.Int64
	doGet         atomic.Int64
	doAction      atomic.Int64
}

func (s *countingFlightServer) GetFlightInfo(context.Context, *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	s.getFlightInfo.Add(1)
	return &flight.FlightInfo{}, nil
}

func (s *countingFlightServer) DoPut(pb.FlightService_DoPutServer) error {
	s.doPut.Add(1)
	return status.Error(codes.Unimplemented, "not supported by the test server")
}

func (s *countingFlightServer) DoGet(*flight.Ticket, pb.FlightService_DoGetServer) error {
	s.doGet.Add(1)
	return status.Error(codes.Unimplemented, "not supported by the test server")
}

func (s *countingFlightServer) DoAction(*flight.Action, pb.FlightService_DoActionServer) error {
	s.doAction.Add(1)
	return status.Error(codes.Unimplemented, "not supported by the test server")
}

func (s *countingFlightServer) total() int64 {
	return s.getFlightInfo.Load() + s.doPut.Load() + s.doGet.Load() + s.doAction.Load()
}

func newCountingExecutor(t *testing.T) (*FlightExecutor, *countingFlightServer) {
	t.Helper()
	srv := &countingFlightServer{}
	grpcSrv := grpc.NewServer()
	pb.RegisterFlightServiceServer(grpcSrv, srv)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	flightCli, err := flight.NewClientWithMiddlewareCtx(ctx, lis.Addr().String(), nil, nil,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("flight client: %v", err)
	}
	t.Cleanup(func() { _ = flightCli.Close() })
	exec := NewFlightExecutorFromClient(&flightsql.Client{Client: flightCli}, "session-1")
	t.Cleanup(func() { _ = exec.Close() })
	return exec, srv
}

// A statement whose argument substitution is refused must never reach the
// worker: no Execute, DoPut, DoGet or action RPC is sent, for both the query
// and the exec path.
func TestFlightExecutorRefusedSubstitutionSendsNoRPC(t *testing.T) {
	exec, srv := newCountingExecutor(t)
	ctx := context.Background()

	refused := []struct {
		query string
		args  []any
	}{
		{"SELECT ?", []any{1}},
		{"SELECT $1, ?", []any{1}},
		{"SELECT ?1", []any{1}},
		{"SELECT $name", []any{1}},
		{"SELECT $0", []any{1}},
		{"SELECT $2", []any{1}},
		{"SELECT $1 /* unterminated", []any{1}},
		{"SELECT $1, U&'x'", []any{1}},
		{"SELECT $1", []any{"nul\x00byte"}},
		{"SELECT $1", []any{"bad\xffutf8"}},
		{"SELECT $1", []any{struct{}{}}},
		{"SELECT 1$1", []any{2}},
	}
	for _, tc := range refused {
		if _, err := exec.QueryContext(ctx, tc.query, tc.args...); !isParamError(err) {
			t.Fatalf("QueryContext(%q): err = %v, want a parameter error", tc.query, err)
		}
		if _, err := exec.ExecContext(ctx, tc.query, tc.args...); !isParamError(err) {
			t.Fatalf("ExecContext(%q): err = %v, want a parameter error", tc.query, err)
		}
	}
	if n := srv.total(); n != 0 {
		t.Fatalf("refused statements sent %d RPCs to the worker, want 0", n)
	}

	// Control: an accepted statement does reach the server, so the zero
	// above is not an artifact of a broken test server.
	rows, err := exec.QueryContext(ctx, "SELECT $1", 1)
	if err != nil {
		t.Fatalf("accepted QueryContext: %v", err)
	}
	_ = rows.Close()
	_, _ = exec.ExecContext(ctx, "UPDATE t SET a = $1", 1)
	if srv.getFlightInfo.Load() != 1 || srv.doPut.Load() != 1 {
		t.Fatalf("accepted statements: GetFlightInfo=%d DoPut=%d, want 1 and 1", srv.getFlightInfo.Load(), srv.doPut.Load())
	}
}

func isParamError(err error) bool {
	var pe *sqlcore.ParamError
	return errors.As(err, &pe)
}
