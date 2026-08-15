package cmd

import (
	"context"
	"os"
	"sync"

	"github.com/mattn/go-isatty"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	filehelpers "github.com/turbot/go-kit/files"
	"github.com/turbot/pipe-fittings/v2/app_specific"
	"github.com/turbot/pipe-fittings/v2/constants"
	"github.com/turbot/pipe-fittings/v2/utils"
	"github.com/turbot/steampipe/v2/pkg/error_helpers"
	"github.com/turbot/steampipe/v2/pkg/statushooks"
)

var exitCode int

// commandMutex protects concurrent access to rootCmd's command list
var commandMutex sync.Mutex

// rootCmd represents the base command when called without any subcommands
var rootCmd = &cobra.Command{
	Use:   "steampipe [--version] [--help] COMMAND [args]",
	Short: "Read cloud resources directly from plugins over HTTP or the CLI",
	Long: `Steampipe: read cloud resources directly from plugins, no database involved.

Read tables from 140+ data sources by talking to plugin processes directly.

Common commands:

  # Install a plugin from the hub - https://hub.steampipe.io
  steampipe plugin install aws

  # Read a table directly from the CLI
  steampipe table get aws_s3_bucket --connection aws

  # Run a simple HTTP server exposing the same reads
  steampipe api-server

  # Get help for a command
  steampipe help table

Documentation: https://steampipe.io/docs
 `,
}

func InitCmd() {
	utils.LogTime("cmd.root.InitCmd start")
	defer utils.LogTime("cmd.root.InitCmd end")

	defaultInstallDir, err := filehelpers.Tildefy(app_specific.DefaultInstallDir)
	error_helpers.FailOnError(err)

	// Set the version after viper has been initialized
	rootCmd.Version = viper.GetString("main.version")
	rootCmd.SetVersionTemplate("Steampipe v{{.Version}}\n")

	// global flags
	rootCmd.PersistentFlags().String(constants.ArgWorkspaceProfile, "default", "The workspace profile to use") // workspace profile profile is a global flag since install-dir(global) can be set through the workspace profile
	rootCmd.PersistentFlags().String(constants.ArgInstallDir, defaultInstallDir, "Path to the Config Directory")

	error_helpers.FailOnError(viper.BindPFlag(constants.ArgInstallDir, rootCmd.PersistentFlags().Lookup(constants.ArgInstallDir)))
	error_helpers.FailOnError(viper.BindPFlag(constants.ArgWorkspaceProfile, rootCmd.PersistentFlags().Lookup(constants.ArgWorkspaceProfile)))

	AddCommands()

	// disable auto completion generation, since we don't want to support
	// powershell yet - and there's no way to disable powershell in the default generator
	rootCmd.CompletionOptions.DisableDefaultCmd = true
	rootCmd.Flags().BoolP(constants.ArgHelp, "h", false, "Help for steampipe")

	// tell OS to reclaim memory immediately
	os.Setenv("GODEBUG", "madvdontneed=1")

}

// AddCommands adds all subcommands to the root command.
//
// This function is thread-safe and can be called concurrently.
// However, it is typically only called during CLI initialization
// in a single-threaded context.
func AddCommands() {
	commandMutex.Lock()
	defer commandMutex.Unlock()

	// explicitly initialise commands here rather than in init functions to allow us to handle errors from the config load
	rootCmd.AddCommand(
		pluginCmd(),
		apiServerCmd(),
		tableCmd(),
		generateCompletionScriptsCmd(),
		loginCmd(),
	)
}

// ResetCommands removes all subcommands from the root command.
//
// This function is thread-safe and can be called concurrently.
// It is primarily used for testing.
func ResetCommands() {
	commandMutex.Lock()
	defer commandMutex.Unlock()

	rootCmd.ResetCommands()
}

func Execute() int {
	utils.LogTime("cmd.root.Execute start")
	defer utils.LogTime("cmd.root.Execute end")

	ctx := createRootContext()

	err := rootCmd.ExecuteContext(ctx)
	if err != nil {
		exitCode = 1
	}
	return exitCode
}

// create the root context - add a status renderer
func createRootContext() context.Context {
	statusRenderer := statushooks.NullHooks
	// if the client is a TTY, inject a status spinner
	if isatty.IsTerminal(os.Stdout.Fd()) {
		statusRenderer = statushooks.NewStatusSpinnerHook()
	}

	ctx := statushooks.AddStatusHooksToContext(context.Background(), statusRenderer)
	return ctx
}
