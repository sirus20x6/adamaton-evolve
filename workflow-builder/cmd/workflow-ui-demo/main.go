// Standalone demo server for testing the workflow builder UI without Temporal.
// Serves the workflow builder API endpoints backed by Postgres.
package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/rs/cors"
	"github.com/sirupsen/logrus"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/activityregistry"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/pluginloader"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/wfvalidate"
	"github.com/sirus20x6/adamomaton-evolve/workflow-builder/workflowstore"
)

const (
	maxRequestBody = 1 << 20 // 1 MiB
	defaultPort    = "7891"  // 8080 is banned per CLAUDE.md
)

// server holds shared state and tracks goroutine lifecycle for graceful
// shutdown.
type server struct {
	store  *workflowstore.Store
	loader *pluginloader.Loader
	wg     sync.WaitGroup
	ctx    context.Context
}

// shortID returns the first 8 characters of id when possible, otherwise the
// full string. Avoids panicking on short IDs.
func shortID(id string) string {
	if len(id) >= 8 {
		return id[:8]
	}
	return id
}

// Package-level pointer kept for the few free functions that still reference
// it. Initialized in main once the server struct is constructed.
var (
	store  *workflowstore.Store
	loader *pluginloader.Loader
	srv    *server
)

func main() {
	// Use os.Exit(1) so deferred cleanup inside run() has a chance to fire.
	// (run's defers complete on return; main here only logs and exits.)
	if err := run(); err != nil {
		log.Printf("ERROR: %v", err)
		os.Exit(1)
	}
}

// run is the testable, error-returning entry point. All resources (store,
// signal handler, HTTP server) are owned by defers inside run() so that an
// early-failure path — bind permission denied, store open failure, etc. —
// still tears down whatever was already constructed. The previous
// log.Fatal() based code path leaked the SQLite store handle and any
// already-loaded plugins on bind errors.
func run() error {
	logger := logrus.New()

	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		return fmt.Errorf("POSTGRES_DSN env var is required; set it to the workflow store DSN (e.g. postgres://user:pass@localhost:5433/gogents?sslmode=disable)")
	}

	st, err := workflowstore.NewStore(dsn, logger)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			log.Printf("store close: %v", err)
		}
	}()

	// Load plugins
	ldr := pluginloader.NewLoader([]string{"plugins/builtin", "plugins/community", "plugins/n8n"}, logger)
	if err := ldr.LoadAll(); err != nil {
		log.Printf("Warning: failed to load plugins: %v", err)
	}

	// Wire activities.PluginExecutor so Temporal-driven plugin runs can
	// dispatch through the executor registry.
	wirePluginExecutor(ldr, logger)

	// Root context propagated into all goroutines so they can bail on
	// shutdown.
	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv = &server{
		store:  st,
		loader: ldr,
		ctx:    rootCtx,
	}
	store = st
	loader = ldr

	apiToken := os.Getenv("API_TOKEN")

	r := mux.NewRouter()
	api := r.PathPrefix("/api/v1").Subrouter()
	api.Use(authMiddleware(apiToken))

	api.HandleFunc("/workflows/activities", listActivities).Methods("GET")
	api.HandleFunc("/workflows/activities/extended", listExtendedActivities).Methods("GET")
	api.HandleFunc("/workflows/roles", listRoles).Methods("GET")
	api.HandleFunc("/workflows/definitions", listDefinitions).Methods("GET")
	api.HandleFunc("/workflows/definitions", createDefinition).Methods("POST")
	api.HandleFunc("/workflows/definitions/{id}", getDefinition).Methods("GET")
	api.HandleFunc("/workflows/definitions/{id}", updateDefinition).Methods("PUT")
	api.HandleFunc("/workflows/definitions/{id}", deleteDefinition).Methods("DELETE")
	api.HandleFunc("/workflows/definitions/{id}/run", runDefinition).Methods("POST")
	api.HandleFunc("/workflows/runs", listRuns).Methods("GET")
	api.HandleFunc("/workflows/runs/{id}", getRun).Methods("GET")

	c := cors.New(cors.Options{
		AllowedOrigins: []string{"http://localhost:3000", "http://localhost:5173", "http://localhost:7891"},
		AllowedMethods: []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowedHeaders: []string{"Authorization", "Content-Type", "X-API-Key"},
	})

	port := defaultPort
	if p := os.Getenv("PORT"); p != "" {
		port = p
	}
	host := os.Getenv("API_BIND_ADDRESS")
	if host == "" {
		host = "127.0.0.1"
	}
	if err := requirePublicBindAuth(host, apiToken); err != nil {
		return err
	}

	if apiToken == "" && isLoopbackHost(host) {
		log.Printf("WARN: API_TOKEN is unset; loopback bind on %s is unauthenticated", host)
	}

	httpSrv := &http.Server{
		Addr:              net.JoinHostPort(host, port),
		Handler:           c.Handler(r),
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		ReadHeaderTimeout: 10 * time.Second,
	}

	log.Printf("Workflow UI demo server listening on %s (port=%s)", httpSrv.Addr, port)
	log.Printf("  API: http://%s/api/v1/workflows/", httpSrv.Addr)

	listenErr := make(chan error, 1)
	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			listenErr <- err
			return
		}
		listenErr <- nil
	}()

	var serveErr error
	select {
	case <-rootCtx.Done():
		log.Println("shutdown requested, closing server")
	case err := <-listenErr:
		if err != nil {
			log.Printf("server error: %v", err)
			serveErr = err
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("graceful shutdown failed: %v", err)
	}

	// Wait for in-flight goroutines (run handlers, async workflow runners)
	// with a deadline so we don't hang forever.
	waitDone := make(chan struct{})
	go func() {
		srv.wg.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
		log.Println("background goroutines completed")
	case <-time.After(30 * time.Second):
		log.Println("WARN: timed out waiting for background goroutines")
	}

	return serveErr
}

// requirePublicBindAuth fails if the bind host resolves to anything other than
// loopback unless API_TOKEN is set.
func requirePublicBindAuth(host, apiToken string) error {
	if apiToken != "" {
		return nil
	}
	if isLoopbackHost(host) {
		return nil
	}
	return fmt.Errorf("API_TOKEN is required when binding workflow UI demo to a non-loopback address (%q)", host)
}

// isLoopbackHost reports whether host is unambiguously a loopback address.
// IP literals are checked directly; hostnames are resolved and ALL resolutions
// must be loopback to count as safe.
func isLoopbackHost(host string) bool {
	if host == "" {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	addrs, err := net.LookupHost(host)
	if err != nil || len(addrs) == 0 {
		return false
	}
	for _, a := range addrs {
		ip := net.ParseIP(a)
		if ip == nil || !ip.IsLoopback() {
			return false
		}
	}
	return true
}

type resp struct {
	Data    interface{} `json:"data,omitempty"`
	Error   string      `json:"error,omitempty"`
	Success bool        `json:"success"`
}

func sendJSON(w http.ResponseWriter, status int, data interface{}) {
	body, err := json.Marshal(data)
	if err != nil {
		log.Printf("sendJSON marshal failed: %v", err)
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if _, err := w.Write(body); err != nil {
		log.Printf("sendJSON write failed: %v", err)
	}
}

func authMiddleware(token string) mux.MiddlewareFunc {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if token == "" || r.Method == http.MethodOptions {
				next.ServeHTTP(w, r)
				return
			}

			supplied := strings.TrimSpace(r.Header.Get("X-API-Key"))
			if supplied == "" {
				auth := strings.TrimSpace(r.Header.Get("Authorization"))
				// Case-insensitive "Bearer " prefix; the literal length is 7.
				if len(auth) >= 7 && strings.EqualFold(auth[:7], "Bearer ") {
					supplied = strings.TrimSpace(auth[7:])
				}
			}

			if subtle.ConstantTimeCompare([]byte(supplied), []byte(token)) != 1 {
				sendJSON(w, http.StatusUnauthorized, resp{Error: "unauthorized", Success: false})
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func listActivities(w http.ResponseWriter, r *http.Request) {
	sendJSON(w, 200, resp{Data: activityregistry.Registry(), Success: true})
}

func listExtendedActivities(w http.ResponseWriter, r *http.Request) {
	if loader == nil || loader.Count() == 0 {
		listActivities(w, r)
		return
	}
	sendJSON(w, 200, resp{Data: map[string]interface{}{
		"nodes":      loader.All(),
		"categories": loader.Categories(),
	}, Success: true})
}

func listRoles(w http.ResponseWriter, r *http.Request) {
	sendJSON(w, 200, resp{Data: map[string]interface{}{
		"roles":  activityregistry.Roles(),
		"groups": activityregistry.RoleGroups(),
	}, Success: true})
}

func listDefinitions(w http.ResponseWriter, r *http.Request) {
	defs, err := store.ListDefinitions()
	if err != nil {
		log.Printf("listDefinitions: %v", err)
		sendJSON(w, 500, resp{Error: "internal error"})
		return
	}
	if defs == nil {
		defs = []workflowstore.WorkflowDefinition{}
	}
	sendJSON(w, 200, resp{Data: defs, Success: true})
}

func createDefinition(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBody)
	var req struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Definition  json.RawMessage `json:"definition"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		sendJSON(w, 400, resp{Error: "invalid body"})
		return
	}
	if req.Name == "" {
		sendJSON(w, 400, resp{Error: "name required"})
		return
	}
	if err := wfvalidate.ValidateDynamicWorkflowDefinition(string(req.Definition)); err != nil {
		sendJSON(w, http.StatusBadRequest, resp{Error: err.Error()})
		return
	}
	def, err := store.CreateDefinition(req.Name, req.Description, string(req.Definition))
	if err != nil {
		log.Printf("createDefinition: %v", err)
		sendJSON(w, 500, resp{Error: "internal error"})
		return
	}
	sendJSON(w, 201, resp{Data: def, Success: true})
}

func getDefinition(w http.ResponseWriter, r *http.Request) {
	def, err := store.GetDefinition(mux.Vars(r)["id"])
	if err != nil {
		sendJSON(w, 404, resp{Error: "not found"})
		return
	}
	sendJSON(w, 200, resp{Data: def, Success: true})
}

func updateDefinition(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBody)
	var req struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Definition  json.RawMessage `json:"definition"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		sendJSON(w, 400, resp{Error: "invalid body"})
		return
	}
	if err := wfvalidate.ValidateDynamicWorkflowDefinition(string(req.Definition)); err != nil {
		sendJSON(w, http.StatusBadRequest, resp{Error: err.Error()})
		return
	}
	def, err := store.UpdateDefinition(mux.Vars(r)["id"], req.Name, req.Description, string(req.Definition))
	if err != nil {
		sendJSON(w, 404, resp{Error: "not found"})
		return
	}
	sendJSON(w, 200, resp{Data: def, Success: true})
}

func deleteDefinition(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	if err := store.DeleteDefinition(id); err != nil {
		sendJSON(w, 404, resp{Error: "not found"})
		return
	}
	sendJSON(w, http.StatusOK, resp{
		Data:    map[string]string{"id": id, "status": "deleted"},
		Success: true,
	})
}

func runDefinition(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBody)
	id := mux.Vars(r)["id"]
	def, err := store.GetDefinition(id)
	if err != nil {
		sendJSON(w, 404, resp{Error: "not found"})
		return
	}

	var params map[string]interface{}
	if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
		// Empty body is OK; malformed JSON is worth a log line.
		if !errors.Is(err, io.EOF) {
			log.Printf("runDefinition decode (definition=%s): %v", def.ID, err)
		}
		params = make(map[string]interface{})
	}
	if params == nil {
		params = make(map[string]interface{})
	}

	// QuickApps definitions actually execute via subprocesses (flutter
	// analyze / flutter test / report writer). Everything else is a fake:
	// the demo server has no Temporal client and no in-process executor that
	// can run a real DynamicWorkflow definition. Rather than create a "run"
	// record and lie that it completed, we validate the definition with the
	// production validator and return the validation result. Production
	// callers should hit the apiserver, which talks to Temporal.
	if !strings.Contains(strings.ToLower(def.Name), "quickapps") {
		if err := wfvalidate.ValidateDynamicWorkflowDefinition(def.Definition); err != nil {
			sendJSON(w, http.StatusBadRequest, resp{
				Error:   fmt.Sprintf("definition failed validation: %v", err),
				Success: false,
			})
			return
		}
		sendJSON(w, http.StatusOK, resp{
			Data: map[string]interface{}{
				"validated":     true,
				"definition_id": def.ID,
				"definition":    def.Name,
				"message":       "Definition validated successfully. Execution requires the production apiserver with a Temporal client; this demo server does not run non-QuickApps workflows.",
			},
			Success: true,
		})
		return
	}

	paramsJSON, err := json.Marshal(params)
	if err != nil {
		log.Printf("runDefinition marshal params (definition=%s): %v", def.ID, err)
		sendJSON(w, 500, resp{Error: "internal error"})
		return
	}

	runID := fmt.Sprintf("demo-%s-%s", shortID(def.ID), uuid.New().String()[:8])
	run, err := store.CreateRun(def.ID, runID, runID, string(paramsJSON))
	if err != nil {
		log.Printf("runDefinition create (definition=%s): %v", def.ID, err)
		sendJSON(w, 500, resp{Error: "internal error"})
		return
	}

	srv.wg.Add(1)
	go func(ctx context.Context, def workflowstore.WorkflowDefinition, params map[string]interface{}, runID string) {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("recovered panic in run %s: %v", runID, r)
				if err := store.UpdateRunStatus(runID, "failed", fmt.Sprintf(`{"panic": "%v"}`, r)); err != nil {
					log.Printf("failed to mark run %s failed after panic: %v", runID, err)
				}
			}
			srv.wg.Done()
		}()
		runQuickAppsWorkflowAsync(ctx, def, params, runID)
	}(srv.ctx, *def, params, run.ID)

	sendJSON(w, 200, resp{
		Data: map[string]interface{}{
			"run":        run,
			"workflowID": run.TemporalID,
			"runID":      run.TemporalRun,
		},
		Success: true,
	})
}

func listRuns(w http.ResponseWriter, r *http.Request) {
	defID := r.URL.Query().Get("definition_id")
	limit := 50
	if l := r.URL.Query().Get("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil {
			limit = n
		}
	}
	runs, err := store.ListRuns(defID, limit)
	if err != nil {
		log.Printf("listRuns: %v", err)
		sendJSON(w, 500, resp{Error: "internal error"})
		return
	}
	if runs == nil {
		runs = []workflowstore.WorkflowRun{}
	}
	sendJSON(w, 200, resp{Data: runs, Success: true})
}

func getRun(w http.ResponseWriter, r *http.Request) {
	run, err := store.GetRun(mux.Vars(r)["id"])
	if err != nil {
		sendJSON(w, 404, resp{Error: "not found"})
		return
	}
	sendJSON(w, 200, resp{Data: run, Success: true})
}
