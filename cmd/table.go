package cmd

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/turbot/go-kit/helpers"
	"github.com/turbot/steampipe/v2/pkg/cmdconfig"
	"github.com/turbot/steampipe/v2/pkg/constants"
	"github.com/turbot/steampipe/v2/pkg/error_helpers"
	"github.com/turbot/steampipe/v2/pkg/plugintable"
)

func tableCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "table [command]",
		Args:  cobra.NoArgs,
		Short: "Read plugin table data directly, without Postgres/SQL",
		Long: `Read plugin table data directly - no Postgres, no FDW, no plugin-manager daemon
involved. There is no SQL support: this reads one table at a time from a plugin,
with optional column selection.`,
	}

	cmd.AddCommand(tableListCmd())
	cmd.AddCommand(tableColumnsCmd())
	cmd.AddCommand(tableGetCmd())
	return cmd
}

// addLauncherFlags registers the flags shared by every table subcommand that starts a plugin
// process.
func addLauncherFlags(builder *cmdconfig.CmdBuilder) *cmdconfig.CmdBuilder {
	return builder.
		AddBoolFlag(constants.ArgNoCache, false, "Disable the plugin-side query cache").
		AddBoolFlag(constants.ArgRequireRateLimiter, false, "Refuse to start reading from a plugin that has no rate limiters configured")
}

func newTableLauncher() *plugintable.Launcher {
	return plugintable.NewLauncher(plugintable.LauncherOptions{
		CacheEnabled:       !viper.GetBool(constants.ArgNoCache),
		CacheTTLSeconds:    300,
		CacheMaxSizeMb:     32,
		RequireRateLimiter: viper.GetBool(constants.ArgRequireRateLimiter),
		Warnf: func(format string, args ...interface{}) {
			fmt.Fprintf(os.Stderr, format+"\n", args...)
		},
	})
}

// withTableRecover wraps a table subcommand's Run function with the same panic-recovery /
// exit-code pattern used elsewhere in cmd/ (e.g. cmd/service.go), so FailOnError calls made by
// error_helpers surface as a friendly message and a specific exit code, rather than an
// undifferentiated panic caught only by main()'s top-level recover.
func withTableRecover(run func(cmd *cobra.Command, args []string)) func(cmd *cobra.Command, args []string) {
	return func(cmd *cobra.Command, args []string) {
		ctx := cmd.Context()
		defer func() {
			if r := recover(); r != nil {
				error_helpers.ShowError(ctx, helpers.ToError(r))
				if exitCode == constants.ExitCodeSuccessful {
					exitCode = constants.ExitCodeInsufficientOrWrongInputs
				}
			}
		}()
		run(cmd, args)
	}
}

func requireConnectionFlag() string {
	connection := viper.GetString("connection")
	if connection == "" {
		error_helpers.FailOnError(fmt.Errorf("--connection is required"))
	}
	return connection
}

func printJSON(v interface{}) {
	b, err := json.MarshalIndent(v, "", "  ")
	error_helpers.FailOnError(err)
	fmt.Println(string(b))
}

func tableListCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Args:  cobra.NoArgs,
		Run:   withTableRecover(runTableListCmd),
		Short: "List tables for a connection",
	}
	addLauncherFlags(cmdconfig.OnCmd(cmd).
		AddStringFlag("connection", "", "connection name (required)"))
	return cmd
}

func runTableListCmd(_ *cobra.Command, _ []string) {
	connection := requireConnectionFlag()

	launcher := newTableLauncher()
	defer launcher.Close()

	tables, err := launcher.GetTables(connection)
	error_helpers.FailOnError(err)
	printJSON(tables)
}

func tableColumnsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "columns <table>",
		Args:  cobra.ExactArgs(1),
		Run:   withTableRecover(runTableColumnsCmd),
		Short: "List columns for a table",
	}
	addLauncherFlags(cmdconfig.OnCmd(cmd).
		AddStringFlag("connection", "", "connection name (required)"))
	return cmd
}

func runTableColumnsCmd(_ *cobra.Command, args []string) {
	connection := requireConnectionFlag()

	launcher := newTableLauncher()
	defer launcher.Close()

	cols, err := launcher.GetColumns(connection, args[0])
	error_helpers.FailOnError(err)

	type columnInfo struct {
		Name string `json:"name"`
		Type string `json:"type"`
	}
	out := make([]columnInfo, len(cols))
	for i, c := range cols {
		out[i] = columnInfo{Name: c.Name, Type: c.Type.String()}
	}
	printJSON(out)
}

func tableGetCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "get <table>",
		Args:  cobra.ExactArgs(1),
		Run:   withTableRecover(runTableGetCmd),
		Short: "Read rows from a plugin table directly, without Postgres/SQL",
	}
	addLauncherFlags(cmdconfig.OnCmd(cmd).
		AddStringFlag("connection", "", "connection name (required)").
		AddStringFlag("columns", "", "comma-separated list of columns to return (default: all columns)").
		AddIntFlag("limit", 0, "maximum number of rows to return (0 = unlimited)").
		AddBoolFlag("ndjson", false, "stream one JSON array per line instead of buffering the full result"))
	return cmd
}

func runTableGetCmd(cmd *cobra.Command, args []string) {
	connection := requireConnectionFlag()
	table := args[0]

	opts := plugintable.Options{Cache: !viper.GetBool(constants.ArgNoCache)}
	if cols := viper.GetString("columns"); cols != "" {
		opts.Columns = strings.Split(cols, ",")
	}
	opts.Limit = viper.GetInt("limit")

	launcher := newTableLauncher()
	defer launcher.Close()

	ctx := cmd.Context()

	if viper.GetBool("ndjson") {
		enc := json.NewEncoder(os.Stdout)
		_, err := launcher.ExecuteTable(ctx, connection, table, opts, func(row []interface{}) error {
			return enc.Encode(row)
		})
		error_helpers.FailOnError(err)
		return
	}

	rows := [][]interface{}{}
	cols, err := launcher.ExecuteTable(ctx, connection, table, opts, func(row []interface{}) error {
		rows = append(rows, row)
		return nil
	})
	error_helpers.FailOnError(err)
	printJSON(map[string]interface{}{"columns": cols, "rows": rows})
}
