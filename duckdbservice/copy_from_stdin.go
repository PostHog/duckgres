package duckdbservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow/flight"
	pb "github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/posthog/duckgres/server"
	"github.com/posthog/duckgres/server/flightclient"
	"github.com/posthog/duckgres/server/pgbinary"
	"github.com/posthog/duckgres/server/sqlcore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// IsCopyFromStdinDescriptor reports whether desc is the custom DoPut
// descriptor used by the control plane to stream a COPY input spool file for
// COPY FROM STDIN. customActionServer.DoPut peeks at the first frame
// of every DoPut stream and routes here when this returns true.
func IsCopyFromStdinDescriptor(desc *flight.FlightDescriptor) bool {
	if desc == nil {
		return false
	}
	if desc.Type != flight.DescriptorPATH {
		return false
	}
	if len(desc.Path) == 0 {
		return false
	}
	return desc.Path[0] == flightclient.CopyFromStdinDescriptorPath
}

// substituteCopyFromStdinPlaceholders fills in the worker-local spool path and
// size. validateCopyFromStdinSQL has already checked that the path placeholder
// sits inside a single-quoted literal, so the path is escaped for one.
func substituteCopyFromStdinPlaceholders(copySQL, tmpPath string, bytesWritten int64) string {
	result := strings.ReplaceAll(copySQL, flightclient.CopyFromStdinPathPlaceholder, strings.ReplaceAll(tmpPath, "'", "''"))
	return strings.ReplaceAll(result, flightclient.CopyFromStdinSizePlaceholder, strconv.FormatInt(bytesWritten, 10))
}

// validateCopyFromStdinSQL checks the statement a COPY upload will run before
// any byte is spooled. The control plane builds it; the worker validates it
// independently because it runs directly on the session connection.
//
//   - Text/CSV uploads must be one COPY <table> [(<columns>)] FROM '<spool>'
//     statement that passes the blocked-function gate.
//   - Native binary uploads must be exactly the INSERT ... SELECT * FROM
//     read_postgres_binary(...) statement the control plane generates for the
//     declared column types. read_postgres_binary stays blocked for client
//     SQL, so the gate cannot be used for this shape.
func validateCopyFromStdinSQL(copySQL string, binaryDatabaseTypeNames []string) error {
	var err error
	if len(binaryDatabaseTypeNames) > 0 {
		err = server.ValidateCopyFromStdinBinaryTemplate(copySQL, binaryDatabaseTypeNames)
	} else {
		err = server.ValidateCopyFromStdinTextTemplate(copySQL)
	}
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "copy-from-stdin: rejected COPY statement: %v", err)
	}
	return nil
}

func copyFromStdinDescriptorRequest(desc *flight.FlightDescriptor) (string, []string, error) {
	if desc == nil || len(desc.Cmd) == 0 {
		return "", nil, status.Error(codes.InvalidArgument, "copy-from-stdin: missing COPY SQL in descriptor.Cmd")
	}
	if len(desc.Path) == 1 {
		copySQL := string(desc.Cmd)
		// Unversioned descriptors are the legacy text/CSV protocol and always
		// carry a COPY statement. Native PostgreSQL binary loads use the
		// versioned structured request below; reject any unversioned non-COPY
		// command without inferring its format from table or function names.
		fields := strings.Fields(copySQL)
		if len(fields) == 0 || !strings.EqualFold(fields[0], "COPY") {
			return "", nil, status.Error(codes.InvalidArgument,
				"copy-from-stdin: native PostgreSQL binary COPY is missing exact schema metadata")
		}
		return copySQL, nil, nil
	}
	if len(desc.Path) != 2 || desc.Path[1] != flightclient.CopyFromStdinPostgresBinaryPathVersion {
		return "", nil, status.Error(codes.InvalidArgument, "copy-from-stdin: unsupported binary COPY schema metadata")
	}
	var request sqlcore.CopyFromStdinRequest
	if err := json.Unmarshal(desc.Cmd, &request); err != nil {
		return "", nil, status.Errorf(codes.InvalidArgument, "copy-from-stdin: invalid binary COPY request: %v", err)
	}
	if request.SQLTemplate == "" || len(request.PostgresBinaryDatabaseTypeNames) == 0 {
		return "", nil, status.Error(codes.InvalidArgument, "copy-from-stdin: incomplete binary COPY request")
	}
	return request.SQLTemplate, request.PostgresBinaryDatabaseTypeNames, nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func preparePostgresBinaryCopy(ctx context.Context, tmpPath string, databaseTypeNames []string) (string, int64, func(), error) {
	if err := ctx.Err(); err != nil {
		return "", 0, func() {}, err
	}
	schema, err := pgbinary.SchemaFromDatabaseTypes(databaseTypeNames)
	if err != nil {
		return "", 0, func() {}, err
	}

	source, err := os.Open(tmpPath)
	if err != nil {
		return "", 0, func() {}, fmt.Errorf("open binary COPY spool: %w", err)
	}
	inspection, inspectErr := pgbinary.InspectProtocolCompleted(&contextReader{ctx: ctx, r: source}, schema)
	closeErr := source.Close()
	if inspectErr != nil {
		return "", 0, func() {}, inspectErr
	}
	if closeErr != nil {
		return "", 0, func() {}, fmt.Errorf("close binary COPY spool: %w", closeErr)
	}

	if !inspection.NeedsRewrite {
		info, err := os.Stat(tmpPath)
		if err != nil {
			return "", 0, func() {}, fmt.Errorf("stat binary COPY spool: %w", err)
		}
		return tmpPath, info.Size(), func() {}, nil
	}

	source, err = os.Open(tmpPath)
	if err != nil {
		return "", 0, func() {}, fmt.Errorf("reopen binary COPY spool: %w", err)
	}
	normalized, err := os.CreateTemp(filepath.Dir(tmpPath), "duckgres-worker-copy-normalized-*.copy")
	if err != nil {
		_ = source.Close()
		return "", 0, func() {}, fmt.Errorf("create normalized binary COPY spool: %w", err)
	}
	normalizedPath := normalized.Name()
	cleanup := func() { _ = os.Remove(normalizedPath) }
	_, rewriteErr := pgbinary.RewriteProtocolCompleted(normalized, &contextReader{ctx: ctx, r: source}, schema)
	sourceCloseErr := source.Close()
	normalizedCloseErr := normalized.Close()
	if rewriteErr != nil {
		cleanup()
		return "", 0, func() {}, rewriteErr
	}
	if sourceCloseErr != nil {
		cleanup()
		return "", 0, func() {}, fmt.Errorf("close binary COPY spool: %w", sourceCloseErr)
	}
	if normalizedCloseErr != nil {
		cleanup()
		return "", 0, func() {}, fmt.Errorf("close normalized binary COPY spool: %w", normalizedCloseErr)
	}
	info, err := os.Stat(normalizedPath)
	if err != nil {
		cleanup()
		return "", 0, func() {}, fmt.Errorf("stat normalized binary COPY spool: %w", err)
	}
	return normalizedPath, info.Size(), cleanup, nil
}

// doCopyFromStdin handles a COPY input spool DoPut from the control plane.
// It writes streamed bytes to a worker-local tempfile, executes the
// COPY SQL with the placeholder substituted, and returns the row count
// in the standard DoPutUpdateResult AppMetadata so the existing client
// drain path continues to work.
func (h *FlightSQLHandler) doCopyFromStdin(
	ctx context.Context,
	first *flight.FlightData,
	stream flight.FlightService_DoPutServer,
) error {
	session, err := h.sessionFromContext(ctx)
	if err != nil {
		return err
	}
	finishOperation, ok := session.beginOperation()
	if busyErr := sessionBusyStatus(ok); busyErr != nil {
		return busyErr
	}
	defer finishOperation()
	endConnWork, ok := session.beginConnWork()
	if !ok {
		return status.Error(codes.NotFound, "session closed")
	}
	finishDrain, err := h.pool.beginDrainWork(session.allowsDrainContinuation(""))
	if drainErr := workerDrainingStatus(err); drainErr != nil {
		endConnWork()
		return drainErr
	}
	if err != nil {
		endConnWork()
		return status.Errorf(codes.Internal, "copy-from-stdin: start drain tracking: %v", err)
	}
	defer endConnWork()
	defer finishDrain()

	desc := first.GetFlightDescriptor()
	copySQL, binaryDatabaseTypeNames, err := copyFromStdinDescriptorRequest(desc)
	if err != nil {
		return err
	}
	if !strings.Contains(copySQL, flightclient.CopyFromStdinPathPlaceholder) {
		return status.Errorf(codes.InvalidArgument,
			"copy-from-stdin: COPY SQL missing %q placeholder", flightclient.CopyFromStdinPathPlaceholder)
	}
	if err := validateCopyFromStdinSQL(copySQL, binaryDatabaseTypeNames); err != nil {
		return err
	}

	spoolDir, err := server.EnsureCopySpoolDir(h.pool.cfg)
	if err != nil {
		return status.Errorf(codes.Internal, "copy-from-stdin: create spool directory: %v", err)
	}
	tmpFile, err := os.CreateTemp(spoolDir, "duckgres-worker-copy-*.copy")
	if err != nil {
		return status.Errorf(codes.Internal, "copy-from-stdin: create tempfile: %v", err)
	}
	tmpPath := tmpFile.Name()
	defer func() {
		_ = os.Remove(tmpPath)
	}()

	var bytesWritten int64
	var frames int
	closed := false
	closeOnce := func() {
		if !closed {
			_ = tmpFile.Close()
			closed = true
		}
	}
	defer closeOnce()

	// Drain the byte stream from the CP. The CP closes send after the
	// last chunk; that surfaces here as io.EOF.
	for {
		// First frame is already in hand from customActionServer.DoPut;
		// any byte payload on it is part of the data stream.
		var data *flight.FlightData
		if first != nil {
			data = first
			first = nil
		} else {
			data, err = stream.Recv()
			if err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				return status.Errorf(codes.Aborted, "copy-from-stdin: recv: %v", err)
			}
		}
		body := data.GetDataBody()
		if len(body) == 0 {
			continue
		}
		n, werr := tmpFile.Write(body)
		if werr != nil {
			return status.Errorf(codes.Internal, "copy-from-stdin: write tempfile: %v", werr)
		}
		bytesWritten += int64(n)
		frames++
	}
	closeOnce()

	loadPath := tmpPath
	loadBytes := bytesWritten
	cleanupPrepared := func() {}
	if len(binaryDatabaseTypeNames) > 0 {
		// Reaching preparation means Flight ended cleanly. The control plane only
		// closes its send side after the frontend sent pgwire CopyDone; CopyFail
		// and transport loss abort the Flight stream before this point.
		loadPath, loadBytes, cleanupPrepared, err = preparePostgresBinaryCopy(ctx, tmpPath, binaryDatabaseTypeNames)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return status.FromContextError(err).Err()
			}
			return status.Errorf(codes.InvalidArgument, "copy-from-stdin: invalid PostgreSQL binary COPY: %v", err)
		}
	}
	defer cleanupPrepared()

	finalSQL := substituteCopyFromStdinPlaceholders(copySQL, loadPath, loadBytes)
	slog.Debug("copy-from-stdin: executing worker load statement",
		"frames", frames, "bytes", bytesWritten, "tmp", tmpPath)

	res, execErr := session.execConn(ctx, finalSQL)
	if execErr != nil {
		if closedErr := sessionClosedStatus(execErr); closedErr != nil {
			return closedErr
		}
		return status.Errorf(codes.InvalidArgument, "failed to execute update: %v", execErr)
	}
	var rowCount int64
	if res != nil {
		rowCount, _ = res.RowsAffected()
	}

	updateResult := &pb.DoPutUpdateResult{RecordCount: rowCount}
	app, mErr := proto.Marshal(updateResult)
	if mErr != nil {
		return status.Errorf(codes.Internal, "marshal DoPutUpdateResult: %v", mErr)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	if err := stream.Send(&flight.PutResult{AppMetadata: app}); err != nil {
		return fmt.Errorf("copy-from-stdin: send PutResult: %w", err)
	}
	return nil
}
