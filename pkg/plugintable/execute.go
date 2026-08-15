package plugintable

import (
	"context"
	"fmt"
	"io"

	"github.com/google/uuid"
	sdkproto "github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
)

// Options controls a single table read. Filtering is deliberately out of scope for v1 (see
// plan notes): the plugin SDK performs zero per-row qual evaluation, so any filter would need
// to be re-applied to every row in Go to be correct - not needed yet.
type Options struct {
	// Columns to return. Empty means "all columns from the schema" - note this is NOT the
	// same as sending an empty column list to the plugin (which the SDK collapses to a single
	// non-hydrate column), so an empty Columns here is expanded to the full list before the
	// request is built.
	Columns []string
	// Limit caps the number of rows returned. 0 means unlimited. This is safe to push down to
	// the plugin only because v1 sends no quals - the SDK counts rows streamed, not rows
	// matching a filter.
	Limit int
	// Cache controls the plugin's per-request cache switch (ANDed with the Launcher's
	// process-level CacheEnabled option).
	Cache bool
}

// ExecuteTable runs a single-table read against a plugin, streaming rows to onRow in the
// order of the returned column list. Returning an error from onRow aborts the scan and that
// error is returned by ExecuteTable. Cancelling ctx (e.g. an HTTP client disconnecting)
// cancels the plugin-side stream.
func (l *Launcher) ExecuteTable(ctx context.Context, connectionName, table string, opts Options, onRow func(row []interface{}) error) ([]string, error) {
	client, conn, err := l.getClient(connectionName)
	if err != nil {
		return nil, err
	}

	schema, err := l.schemaFor(connectionName)
	if err != nil {
		return nil, err
	}
	tableSchema, ok := schema.Schema[table]
	if !ok {
		return nil, newValidationError("table %q not found for connection %q", table, connectionName)
	}

	known := make(map[string]bool, len(tableSchema.Columns))
	allCols := make([]string, 0, len(tableSchema.Columns))
	for _, c := range tableSchema.Columns {
		known[c.Name] = true
		allCols = append(allCols, c.Name)
	}

	cols := opts.Columns
	if len(cols) == 0 {
		// an empty QueryContext.Columns does NOT mean "all" to the SDK - it collapses to one
		// non-hydrate column - so we must enumerate explicitly.
		cols = allCols
	}
	for _, c := range cols {
		if !known[c] {
			return nil, newValidationError("column %q does not exist on table %q", c, table)
		}
	}

	var limit *sdkproto.NullableInt
	if opts.Limit > 0 {
		// Value:0 would mean "zero rows", not unlimited - never send it
		limit = &sdkproto.NullableInt{Value: int64(opts.Limit)}
	}

	stream, _, cancel, err := client.Execute(&sdkproto.ExecuteRequest{
		Table:      table,
		Connection: conn.Name,
		CallId:     uuid.New().String(), // deduped server-side; must be fresh per call
		QueryContext: &sdkproto.QueryContext{
			Columns: cols,
		},
		ExecuteConnectionData: map[string]*sdkproto.ExecuteConnectionData{
			conn.Name: {Limit: limit, CacheEnabled: opts.Cache},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute against connection %q: %w", connectionName, err)
	}
	defer cancel()

	// Execute's own returned context is independent of ours - propagate cancellation of the
	// caller's context (e.g. an HTTP client disconnecting) into the plugin-side stream.
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			cancel()
		case <-done:
		}
	}()

	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			// the terminal stream status is authoritative - rows may already have been
			// delivered via onRow before this error arrives, so callers must not infer
			// success purely from having received rows.
			return cols, err
		}
		if resp.Row == nil {
			continue
		}

		row := make([]interface{}, len(cols))
		for i, name := range cols {
			// projecting strictly by requested column name also drops the extra
			// _ctx/sp_ctx/sp_connection_name columns every row carries.
			v, err := unwrapColumn(resp.Row.Columns[name])
			if err != nil {
				return cols, err
			}
			row[i] = v
		}
		if err := onRow(row); err != nil {
			return cols, err
		}
	}

	return cols, nil
}
