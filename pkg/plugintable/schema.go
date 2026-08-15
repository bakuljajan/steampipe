package plugintable

import (
	"fmt"
	"sort"

	sdkproto "github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe/v2/pkg/steampipeconfig"
)

// ConnectionInfo is the JSON-friendly summary of a configured connection.
type ConnectionInfo struct {
	Name   string `json:"name"`
	Plugin string `json:"plugin"`
	Type   string `json:"type"`
}

// ListConnections returns every configured connection straight from the loaded HCL config.
// It starts no plugin process.
func ListConnections() []ConnectionInfo {
	conns := steampipeconfig.GlobalConfig.Connections
	res := make([]ConnectionInfo, 0, len(conns))
	for _, c := range conns {
		res = append(res, ConnectionInfo{Name: c.Name, Plugin: c.Plugin, Type: c.Type})
	}
	sort.Slice(res, func(i, j int) bool { return res[i].Name < res[j].Name })
	return res
}

// schemaFor returns the (cached) plugin schema for a connection, starting its plugin process
// if necessary.
func (l *Launcher) schemaFor(connectionName string) (*sdkproto.Schema, error) {
	client, conn, err := l.getClient(connectionName)
	if err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	pc, ok := l.clients[conn.Plugin]
	if !ok {
		// should not happen: getClient always populates this before returning
		return nil, fmt.Errorf("internal error: no cached client for connection %q", connectionName)
	}
	if s, cached := pc.schemas[connectionName]; cached {
		return s, nil
	}

	schema, err := client.GetSchema(conn.Name)
	if err != nil {
		return nil, fmt.Errorf("failed to get schema for connection %q: %w", connectionName, err)
	}
	pc.schemas[connectionName] = schema
	return schema, nil
}

// GetTables returns the sorted table names a connection provides.
func (l *Launcher) GetTables(connectionName string) ([]string, error) {
	schema, err := l.schemaFor(connectionName)
	if err != nil {
		return nil, err
	}
	tables := make([]string, 0, len(schema.Schema))
	for name := range schema.Schema {
		tables = append(tables, name)
	}
	sort.Strings(tables)
	return tables, nil
}

// GetColumns returns the column definitions (name, type, description) for a table.
func (l *Launcher) GetColumns(connectionName, table string) ([]*sdkproto.ColumnDefinition, error) {
	schema, err := l.schemaFor(connectionName)
	if err != nil {
		return nil, err
	}
	ts, ok := schema.Schema[table]
	if !ok {
		return nil, newValidationError("table %q not found for connection %q", table, connectionName)
	}
	return ts.Columns, nil
}
