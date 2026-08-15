package cmd

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/turbot/go-kit/helpers"
	"github.com/turbot/steampipe/v2/pkg/apiserver"
	"github.com/turbot/steampipe/v2/pkg/cmdconfig"
	"github.com/turbot/steampipe/v2/pkg/constants"
	"github.com/turbot/steampipe/v2/pkg/error_helpers"
	"github.com/turbot/steampipe/v2/pkg/plugintable"
)

func apiServerCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "api-server",
		Args:  cobra.NoArgs,
		Run:   runAPIServerCmd,
		Short: "Run Steampipe as a simple HTTP query server",
		Long: `Run a minimal HTTP server that reads plugin table data directly - no Postgres,
no FDW, no plugin-manager daemon involved. There is no SQL support: this reads one
table at a time from a plugin, with optional column selection.

Endpoints:
  GET /health
  GET /connections
  GET /connections/{conn}/tables
  GET /connections/{conn}/tables/{table}/columns
  GET /connections/{conn}/tables/{table}?columns=a,b&limit=N&format=json|ndjson&cache=false
`,
	}

	cmdconfig.OnCmd(cmd).
		AddIntFlag(constants.ArgHTTPPort, constants.HTTPServerDefaultPort, "HTTP server port").
		AddStringFlag(constants.ArgHTTPListenAddresses, constants.HTTPServerDefaultListenAddresses, "HTTP listen address").
		AddIntFlag(constants.ArgMaxConcurrentQueries, 4, "Maximum number of concurrent table reads").
		AddBoolFlag(constants.ArgNoCache, false, "Disable the plugin-side query cache").
		AddBoolFlag(constants.ArgRequireRateLimiter, false, "Refuse to start reading from a plugin that has no rate limiters configured")

	return cmd
}

func runAPIServerCmd(cmd *cobra.Command, _ []string) {
	ctx := cmd.Context()
	defer func() {
		if r := recover(); r != nil {
			error_helpers.ShowError(ctx, helpers.ToError(r))
			if exitCode == constants.ExitCodeSuccessful {
				exitCode = constants.ExitCodeUnknownErrorPanic
			}
		}
	}()

	ctx, cancel := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer cancel()

	launcher := plugintable.NewLauncher(plugintable.LauncherOptions{
		CacheEnabled:       !viper.GetBool(constants.ArgNoCache),
		CacheTTLSeconds:    300,
		CacheMaxSizeMb:     32,
		RequireRateLimiter: viper.GetBool(constants.ArgRequireRateLimiter),
		Warnf: func(format string, args ...interface{}) {
			fmt.Fprintf(os.Stderr, format+"\n", args...)
		},
	})
	defer launcher.Close()

	srv := apiserver.NewServer(launcher, int64(viper.GetInt(constants.ArgMaxConcurrentQueries)))
	addr := fmt.Sprintf("%s:%d", viper.GetString(constants.ArgHTTPListenAddresses), viper.GetInt(constants.ArgHTTPPort))
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		// ReadTimeout/WriteTimeout intentionally left unset: a table read may legitimately run
		// for an hour (this is a long-poll endpoint by design).
	}

	serveErrCh := make(chan error, 1)
	go func() {
		fmt.Printf("Steampipe API server listening on http://%s\n", addr)
		err := httpSrv.ListenAndServe()
		if err != nil && err != http.ErrServerClosed {
			serveErrCh <- err
			return
		}
		close(serveErrCh)
	}()

	select {
	case <-ctx.Done():
	case err, ok := <-serveErrCh:
		if ok && err != nil {
			error_helpers.ShowError(ctx, err)
			exitCode = constants.ExitCodeServiceStartupFailure
			return
		}
	}

	fmt.Println("Stopping Steampipe API server...")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	_ = httpSrv.Shutdown(shutdownCtx) // waits for in-flight requests, including long-running reads
}
