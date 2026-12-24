package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRetentionProtectsBaseAndLast(t *testing.T) {
	now := time.Now().UTC()
	records := map[string]Archive{
		"01": {ID: "01", Time: now.Add(-15 * 24 * time.Hour)},
		"02": {ID: "02", Time: now.Add(-13 * 24 * time.Hour), Base: "01"},
		"03": {ID: "03", Time: now.Add(-12 * 24 * time.Hour), Recovered: true},
		"04": {ID: "04", Time: now.Add(-10 * 24 * time.Hour)},
		"05": {ID: "05", Time: now.Add(-24 * time.Hour), Base: "04"},
		"06": {ID: "06", Time: now},
	}
	policy := Job{Days: 3, Keep: 1}
	if v := strings.Join(expired(records, records["06"], policy), ","); v != "02,01" {
		t.Fatal(v)
	}
	for _, a := range []Archive{records["05"], records["04"], {ID: "06", Recovered: true}} {
		if len(expired(records, a, policy)) != 0 {
			t.Error("pruned without latest success")
		}
	}
	if len(expired(records, records["06"], Job{Keep: 1})) != 0 {
		t.Fatal("retention should be disabled")
	}
	if len(expired(records, records["06"], Job{Days: 1, Keep: 6})) != 0 {
		t.Fatal("ignored keepLast")
	}
}
func TestRejectForeignManifest(t *testing.T) {
	j := Job{ID: "db", Engine: "postgres", Database: "source"}
	a := task{j: j}.newArchive("full")
	a.Size = 7
	a.Files = []File{{dumpFile, 7, strings.Repeat("a", 64)}}
	valid := map[string]int64{dumpFile: 7}
	if !a.valid(j, a.ID, valid) {
		t.Fatal("valid archive rejected")
	}
	if a.valid(j, a.ID, map[string]int64{dumpFile: 5}) {
		t.Error("wrong size")
	}
	if a.valid(j, a.ID, map[string]int64{dumpFile: 7, "other": 2}) {
		t.Error("extra data")
	}
	a.Engine = "clickhouse"
	if a.valid(j, a.ID, valid) {
		t.Error("foreign engine")
	}
	a.Engine = j.Engine
	a.Files[0].Path = "../outside"
	if a.valid(j, a.ID, map[string]int64{"../outside": 7}) {
		t.Error("path escape")
	}
}
func TestDamagedDatabase(t *testing.T) {
	d := t.TempDir()
	p := filepath.Join(d, "catalog.db")
	if e := os.WriteFile(p, []byte("invalid SQLite file"), 0600); e != nil {
		t.Fatal(e)
	}
	db, e := openDB(d)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	hits, _ := filepath.Glob(filepath.Join(d, "damaged-catalog-*", "catalog.db"))
	if len(hits) != 1 {
		t.Fatal("damaged file not preserved")
	}
}
func TestCredentialsAndSchedules(t *testing.T) {
	c := Config{Storage: Storage{Endpoint: "http://gateway:9000", Bucket: "backups", Access: "key", Secret: "sensitive"}, Jobs: []Job{{ID: "pg", Engine: "postgres", Host: "db", Database: "shop", User: "backup", Password: "private", Full: "10 1 * * *"}}}
	if e := c.validate(Config{}); e != nil {
		t.Fatal(e)
	}
	v := c.public()
	raw, _ := json.Marshal(v)
	if strings.Contains(string(raw), "private") || strings.Contains(string(raw), "sensitive") {
		t.Fatal("credentials in GET")
	}
	if e := v.validate(c); e != nil || v.Jobs[0].Password != "private" {
		t.Fatal("lost credentials")
	}
	v = c.public()
	v.Storage.Endpoint = "http://another"
	if v.validate(c) == nil {
		t.Fatal("forwarded old secret")
	}
	v = c.public()
	v.Jobs[0].Full = "bad"
	if v.validate(c) == nil {
		t.Fatal("bad cron")
	}
	v = c.public()
	v.Jobs[0].Diff = "0 * * * *"
	if v.validate(c) == nil {
		t.Fatal("diff on PostgreSQL")
	}
	if endpoint("https://user:pass@bucket") {
		t.Fatal("credentials in URL")
	}
}
func TestRestoreTarget(t *testing.T) {
	m := manager{config: Config{Jobs: []Job{{ID: "pg", Database: "source"}}}}
	api := m.routes("test")
	id := task{j: m.config.Jobs[0]}.newArchive("full").ID
	for _, target := range []string{"source", "x;drop", "-d", ""} {
		body, _ := json.Marshal(map[string]string{"archive": id, "target": target})
		r := httptest.NewRequest("POST", "/v1/jobs/pg/restore", strings.NewReader(string(body)))
		r.Header.Set("Authorization", "Bearer test")
		rr := httptest.NewRecorder()
		api.ServeHTTP(rr, r)
		if rr.Code != 400 {
			t.Fatalf("allowed %q", target)
		}
	}
	rr := httptest.NewRecorder()
	api.ServeHTTP(rr, httptest.NewRequest("GET", "/v1/config", nil))
	if rr.Code != 401 {
		t.Fatal("open admin")
	}
}
func TestJobHistoryAfterRestart(t *testing.T) {
	d := t.TempDir()
	db, e := openDB(d)
	if e != nil {
		t.Fatal(e)
	}
	m := manager{db: db}
	if e = m.save(Run{ID: "123", State: "running"}); e != nil {
		t.Fatal(e)
	}
	db.Close()
	db, e = openDB(d)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	var state string
	if e = db.QueryRowContext(context.Background(), "select json_extract(body,'$.state') from runs where id='123'").Scan(&state); e != nil || state != "interrupted" {
		t.Fatal(e, state)
	}
}
