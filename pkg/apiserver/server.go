// Package apiserver is a minimal HTTP layer over pkg/plugintable - no framework, standard
// library net/http only, matching the "simple" scope of this feature.
package apiserver

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"golang.org/x/sync/semaphore"

	"github.com/turbot/steampipe/v2/pkg/plugintable"
)

// writeLaunchError picks an HTTP status based on whether err is a plugintable.ValidationError
// (bad connection/table/column name - a client mistake) or a genuine failure to talk to the
// plugin process (a server-side problem).
func writeLaunchError(w http.ResponseWriter, err error) {
	var verr *plugintable.ValidationError
	if errors.As(err, &verr) {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeError(w, http.StatusInternalServerError, err.Error())
}

// Server is an http.Handler factory wrapping a shared plugintable.Launcher (so plugin
// processes are reused across requests) and a concurrency cap.
//
// Bypassing the plugin-manager daemon means bypassing its protections too: the plugin SDK's
// per-Execute concurrency caps (STEAMPIPE_MAX_CONCURRENT_ROWS / _CONNECTIONS) multiply across
// concurrent requests, so this is the only backstop against an unbounded number of
// simultaneous scans against a single plugin.
type Server struct {
	launcher *plugintable.Launcher
	querySem *semaphore.Weighted
}

// NewServer creates a Server. maxConcurrentQueries <= 0 defaults to 4.
func NewServer(launcher *plugintable.Launcher, maxConcurrentQueries int64) *Server {
	if maxConcurrentQueries <= 0 {
		maxConcurrentQueries = 4
	}
	return &Server{launcher: launcher, querySem: semaphore.NewWeighted(maxConcurrentQueries)}
}

// Handler returns the server's http.Handler. Go 1.22+ ServeMux path variables ({conn},
// {table}) are used - this repo builds with Go 1.26.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /connections", s.handleListConnections)
	mux.HandleFunc("GET /connections/{conn}/tables", s.handleListTables)
	mux.HandleFunc("GET /connections/{conn}/tables/{table}/columns", s.handleListColumns)
	mux.HandleFunc("GET /connections/{conn}/tables/{table}", s.handleReadTable)
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleListConnections(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, plugintable.ListConnections())
}

func (s *Server) handleListTables(w http.ResponseWriter, r *http.Request) {
	tables, err := s.launcher.GetTables(r.PathValue("conn"))
	if err != nil {
		writeLaunchError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string][]string{"tables": tables})
}

type columnInfo struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

func (s *Server) handleListColumns(w http.ResponseWriter, r *http.Request) {
	cols, err := s.launcher.GetColumns(r.PathValue("conn"), r.PathValue("table"))
	if err != nil {
		writeLaunchError(w, err)
		return
	}
	out := make([]columnInfo, len(cols))
	for i, c := range cols {
		out[i] = columnInfo{Name: c.Name, Type: c.Type.String()}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleReadTable(w http.ResponseWriter, r *http.Request) {
	if !s.querySem.TryAcquire(1) {
		writeError(w, http.StatusTooManyRequests, "too many concurrent reads in progress, try again shortly")
		return
	}
	defer s.querySem.Release(1)

	conn := r.PathValue("conn")
	table := r.PathValue("table")
	q := r.URL.Query()

	opts := plugintable.Options{Cache: true}
	if colsParam := q.Get("columns"); colsParam != "" {
		opts.Columns = strings.Split(colsParam, ",")
	}
	if limitParam := q.Get("limit"); limitParam != "" {
		n, err := strconv.Atoi(limitParam)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "invalid 'limit' parameter")
			return
		}
		opts.Limit = n
	}
	if cacheParam := q.Get("cache"); cacheParam != "" {
		opts.Cache = cacheParam != "false"
	}

	if q.Get("format") == "ndjson" {
		s.streamNDJSON(w, r, conn, table, opts)
		return
	}
	s.writeBufferedJSON(w, r, conn, table, opts)
}

func (s *Server) writeBufferedJSON(w http.ResponseWriter, r *http.Request, conn, table string, opts plugintable.Options) {
	rows := [][]interface{}{}
	cols, err := s.launcher.ExecuteTable(r.Context(), conn, table, opts, func(row []interface{}) error {
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		writeLaunchError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"columns": cols, "rows": rows})
}

// streamNDJSON writes one JSON array (one row) per line, flushing after each row. This is
// required for large tables so the plugin's own backpressure (a slow consumer blocks the
// plugin's API paging) actually reaches the HTTP client, instead of us buffering an
// unbounded result in memory before responding.
func (s *Server) streamNDJSON(w http.ResponseWriter, r *http.Request, conn, table string, opts plugintable.Options) {
	w.Header().Set("Content-Type", "application/x-ndjson")
	flusher, _ := w.(http.Flusher)
	enc := json.NewEncoder(w)

	_, err := s.launcher.ExecuteTable(r.Context(), conn, table, opts, func(row []interface{}) error {
		if err := enc.Encode(row); err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		return nil
	})
	if err != nil {
		// headers and part of the body may already be written - best-effort trailer line
		// so the client at least sees that something went wrong.
		_ = enc.Encode(map[string]string{"error": err.Error()})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
