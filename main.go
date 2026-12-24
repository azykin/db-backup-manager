package main

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/mattn/go-sqlite3"
	"github.com/robfig/cron/v3"
)

type Run struct {
	ID        string     `json:"id"`
	Job       string     `json:"job"`
	Operation string     `json:"operation"`
	Archive   string     `json:"archive,omitempty"`
	Target    string     `json:"target,omitempty"`
	State     string     `json:"state"`
	Message   string     `json:"message,omitempty"`
	Created   time.Time  `json:"created"`
	Finished  *time.Time `json:"finished,omitempty"`
}
type manager struct {
	mu         sync.Mutex
	config     Config
	dir        string
	db         *sql.DB
	queue      chan Run
	pending    int
	generation int
	schedule   *cron.Cron
	timeout    time.Duration
}

func openDB(dir string) (*sql.DB, error) {
	db, e := initDB(dir)
	if e == nil {
		return db, nil
	}
	var cause sqlite3.Error
	if !errors.As(e, &cause) || (cause.Code != sqlite3.ErrCorrupt && cause.Code != sqlite3.ErrNotADB) {
		return nil, e
	}
	// Never discard the original SQLite files, even when they are unreadable.
	quarantine, err := os.MkdirTemp(dir, "damaged-catalog-")
	if err != nil {
		return nil, err
	}
	for _, name := range []string{"catalog.db-wal", "catalog.db-shm", "catalog.db-journal", "catalog.db"} {
		if err = os.Rename(filepath.Join(dir, name), filepath.Join(quarantine, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	log.Print("damaged catalog quarantined, rebuilding from storage")
	return initDB(dir)
}
func initDB(dir string) (*sql.DB, error) {
	db, e := sql.Open("sqlite3", filepath.Join(dir, "catalog.db")+"?_busy_timeout=5000&_journal_mode=WAL&_synchronous=FULL")
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(1)
	var ok string
	if e = db.QueryRow("PRAGMA quick_check").Scan(&ok); e != nil {
		db.Close()
		return nil, e
	}
	if ok != "ok" {
		db.Close()
		return nil, sqlite3.Error{Code: sqlite3.ErrCorrupt}
	}
	_, e = db.Exec(`CREATE TABLE IF NOT EXISTS archives(job TEXT,id TEXT,body BLOB,PRIMARY KEY(job,id));
 CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY,body TEXT NOT NULL);
 UPDATE runs SET body=json_set(body,'$.state','interrupted') WHERE json_extract(body,'$.state') IN ('queued','running');`)
	if e != nil {
		db.Close()
		return nil, e
	}
	return db, nil
}
func (m *manager) save(r Run) error {
	raw, _ := json.Marshal(r)
	_, e := m.db.Exec("INSERT OR REPLACE INTO runs(id,body) VALUES(?,?)", r.ID, string(raw))
	return e
}

// Must be called under m.mu. The bounded queue serializes retention, restore,
// reindex and backup operations and applies backpressure to the caller.
func (m *manager) enqueue(j Job, op, id, target string) (Run, error) {
	if len(m.queue) == cap(m.queue) {
		return Run{}, errors.New("queue full")
	}
	r := Run{ID: fmt.Sprintf("%x", random8()), Job: j.ID, Operation: op, State: "queued", Created: time.Now().UTC(), Archive: id, Target: target}
	if e := m.save(r); e != nil {
		return r, e
	}
	m.pending++
	m.queue <- r
	return r, nil
}
func (m *manager) configure(c Config) {
	if m.schedule != nil {
		m.schedule.Stop()
	}
	m.config = c
	m.generation++
	gen := m.generation
	m.schedule = cron.New(cron.WithLocation(time.UTC))
	for _, j := range c.Jobs {
		for op, spec := range map[string]string{"full": j.Full, "diff": j.Diff} {
			if spec == "" {
				continue
			}
			_, _ = m.schedule.AddFunc(spec, func() {
				m.mu.Lock()
				defer m.mu.Unlock()
				if gen != m.generation {
					return
				}
				if _, e := m.enqueue(j, op, "", ""); e != nil {
					log.Printf("cannot enqueue scheduled %s for %s", op, j.ID)
				}
			})
		}
		if _, e := m.enqueue(j, "reindex", "", ""); e != nil {
			log.Print("cannot enqueue reindex for ", j.ID)
		}
	}
	m.schedule.Start()
}
func safeMessage(e error) string {
	// Do not export SDK error bodies, SQL, subprocess stderr or connection URLs.
	msg := e.Error()
	for _, s := range []string{"operation error S3", "https://", "http://"} {
		if i := strings.Index(msg, s); i >= 0 {
			return msg[:i] + "storage request failed"
		}
	}
	if len(msg) > 400 {
		return "operation failed"
	}
	return msg
}
func (m *manager) execute(ctx context.Context, r Run) {
	m.mu.Lock()
	gen := m.generation
	j, _ := m.config.find(r.Job)
	s := newStore(m.config.Storage)
	m.mu.Unlock()
	defer func() { m.mu.Lock(); m.pending--; m.mu.Unlock() }()
	r.State = "running"
	if m.save(r) != nil {
		log.Print("cannot persist run state")
		return
	}
	work, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	t := task{j, s, m.db, m.dir, work}
	var e error
	switch r.Operation {
	case "reindex":
		_, e = t.scan()
		if e != nil {
			select {
			case <-work.Done():
			case <-time.After(3 * time.Second):
				_, e = t.scan()
			}
		}
		if e != nil && ctx.Err() == nil {
			time.AfterFunc(5*time.Minute, func() {
				m.mu.Lock()
				defer m.mu.Unlock()
				if gen == m.generation && ctx.Err() == nil {
					if _, err := m.enqueue(j, "reindex", "", ""); err != nil {
						log.Print("cannot retry catalog scan")
					}
				}
			})
		}
	case "full", "diff":
		var a Archive
		a, e = t.backup(r.Operation)
		if e == nil || strings.HasPrefix(e.Error(), "backup saved,") {
			r.Archive = a.ID
		}
	case "restore":
		e = t.restore(r.Archive, r.Target)
	default:
		e = errors.New("unsupported operation")
	}
	now := time.Now().UTC()
	r.Finished = &now
	r.State = "succeeded"
	if e != nil {
		r.State = "failed"
		r.Message = safeMessage(e)
		if strings.HasPrefix(r.Message, "backup saved,") {
			r.State = "warning"
		}
	}
	if m.save(r) != nil {
		log.Print("cannot save completed run")
	}
	log.Printf("run=%s job=%s operation=%s state=%s", r.ID, r.Job, r.Operation, r.State)
}
func (m *manager) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case r := <-m.queue:
			if ctx.Err() != nil {
				return
			}
			m.execute(ctx, r)
		}
	}
}
func reply(w http.ResponseWriter, n int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(n)
	_ = json.NewEncoder(w).Encode(v)
}
func (m *manager) routes(token string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if m.db.PingContext(r.Context()) != nil {
			http.Error(w, "catalog unavailable", 503)
			return
		}
		reply(w, 200, "up")
	})
	mux.HandleFunc("GET /v1/config", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		c := m.config.public()
		m.mu.Unlock()
		reply(w, 200, c)
	})
	mux.HandleFunc("PUT /v1/config", func(w http.ResponseWriter, r *http.Request) {
		var c Config
		if e := decode(http.MaxBytesReader(w, r.Body, 1<<20), &c); e != nil {
			http.Error(w, e.Error(), 400)
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.pending > 0 {
			http.Error(w, "jobs in progress", 409)
			return
		}
		if len(c.Jobs) > cap(m.queue) {
			http.Error(w, "too many jobs", 400)
			return
		}
		if e := c.validate(m.config); e != nil {
			http.Error(w, e.Error(), 400)
			return
		}
		if e := saveConfig(m.dir, c); e != nil {
			http.Error(w, "cannot persist config", 500)
			return
		}
		m.configure(c)
		reply(w, 200, c.public())
	})
	mux.HandleFunc("POST /v1/jobs/{id}/{op}", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		j, ok := m.config.find(r.PathValue("id"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		op := r.PathValue("op")
		var req struct {
			Archive string `json:"archive"`
			Target  string `json:"target"`
		}
		switch op {
		case "restore":
			if decode(http.MaxBytesReader(w, r.Body, 4096), &req) != nil || !archiveName.MatchString(req.Archive) || !dbName.MatchString(req.Target) || req.Target == j.Database {
				http.Error(w, "archive and fresh target database required", 400)
				return
			}
		case "diff":
			if j.Engine != "clickhouse" {
				http.Error(w, "requires clickhouse", 400)
				return
			}
		case "full", "reindex":
		default:
			http.NotFound(w, r)
			return
		}
		run, e := m.enqueue(j, op, req.Archive, req.Target)
		if e != nil {
			http.Error(w, "queue unavailable", 503)
			return
		}
		reply(w, 202, run)
	})
	mux.HandleFunc("GET /v1/runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		var raw []byte
		if m.db.QueryRow("SELECT body FROM runs WHERE id=?", r.PathValue("id")).Scan(&raw) != nil {
			http.NotFound(w, r)
			return
		}
		reply(w, 200, json.RawMessage(raw))
	})
	mux.HandleFunc("GET /v1/runs", func(w http.ResponseWriter, r *http.Request) {
		m.list(w, "SELECT body FROM runs ORDER BY rowid DESC LIMIT 100")
	})
	mux.HandleFunc("GET /v1/jobs/{id}/archives", func(w http.ResponseWriter, r *http.Request) {
		m.list(w, "SELECT json_remove(body,'$.files') FROM archives WHERE job=? ORDER BY id DESC", r.PathValue("id"))
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.Path != "/healthz" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			http.Error(w, "unauthorized", 401)
			return
		}
		mux.ServeHTTP(w, r)
	})
}
func (m *manager) list(w http.ResponseWriter, q string, args ...any) {
	rows, e := m.db.Query(q, args...)
	if e != nil {
		http.Error(w, "catalog unavailable", 500)
		return
	}
	defer rows.Close()
	arr := []json.RawMessage{}
	for rows.Next() {
		var raw []byte
		if rows.Scan(&raw) != nil {
			http.Error(w, "invalid catalog", 500)
			return
		}
		arr = append(arr, raw)
	}
	if rows.Err() != nil {
		http.Error(w, "catalog read failed", 500)
		return
	}
	reply(w, 200, arr)
}
func main() {
	syscall.Umask(0077)
	admin := os.Getenv("ADMIN_TOKEN")
	if len(admin) < 20 {
		log.Fatal("ADMIN_TOKEN must have at least 20 characters")
	}
	dir := env("DATA_DIR", "/data")
	if e := os.MkdirAll(dir, 0700); e != nil {
		log.Fatal(e)
	}
	c, e := loadConfig(dir)
	if e != nil {
		log.Fatal(e)
	}
	db, e := openDB(dir)
	if e != nil {
		log.Fatal(e)
	}
	defer db.Close()
	timeout, e := time.ParseDuration(env("JOB_TIMEOUT", "6h"))
	if e != nil || timeout <= 0 {
		log.Fatal("invalid JOB_TIMEOUT")
	}
	m := &manager{dir: dir, db: db, queue: make(chan Run, 100), timeout: timeout}
	if len(c.Jobs) > cap(m.queue) {
		log.Fatal("too many jobs")
	}
	m.mu.Lock()
	m.configure(c)
	m.mu.Unlock()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	finished := make(chan struct{})
	go func() { m.worker(ctx); close(finished) }()
	srv := &http.Server{Addr: env("ADMIN_ADDR", ":8080"), Handler: m.routes(admin), ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second}
	go func() {
		if e := srv.ListenAndServe(); e != nil && !errors.Is(e, http.ErrServerClosed) {
			log.Fatal(e)
		}
	}()
	<-ctx.Done()
	drain, stop := context.WithTimeout(context.Background(), 15*time.Second)
	defer stop()
	_ = srv.Shutdown(drain)
	m.schedule.Stop()
	select {
	case <-finished:
	case <-drain.Done():
	}
}
