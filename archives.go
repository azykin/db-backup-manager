package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"regexp"
	"sort"
	"strings"
	"time"
)

const stamp = "20060102T150405.000000000Z"

var archiveName = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}\.[0-9]{9}Z-(full|diff)-[a-f0-9]{16}$`)
var digestName = regexp.MustCompile("^[0-9a-f]{64}$")

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

type Archive struct {
	ID        string    `json:"id"`
	Job       string    `json:"job"`
	Engine    string    `json:"engine"`
	Database  string    `json:"database"`
	Time      time.Time `json:"time"`
	Base      string    `json:"base,omitempty"`
	Files     []File    `json:"files,omitempty"`
	Size      int64     `json:"bytes"`
	Recovered bool      `json:"recovered,omitempty"`
}

func (a Archive) valid(j Job, id string, listing map[string]int64) bool {
	if a.ID != id || !archiveName.MatchString(id) || a.Database != j.Database || a.Job != j.ID || a.Engine != j.Engine || !strings.HasPrefix(id, a.Time.UTC().Format(stamp)+"-") {
		return false
	}
	if strings.Contains(id, "-diff-") != (a.Base != "") {
		return false
	}
	if a.Base != "" && (j.Engine != "clickhouse" || !archiveName.MatchString(a.Base) || !strings.Contains(a.Base, "-full-") || a.Base >= id) {
		return false
	}
	if len(a.Files) == 0 || len(a.Files) != len(listing) {
		return false
	}
	used := map[string]bool{}
	var total int64
	for _, f := range a.Files {
		sz, ok := listing[f.Path]
		if !ok || f.Size != sz || sz < 0 || !digestName.MatchString(f.SHA) || used[f.Path] || path.Clean(f.Path) != f.Path || strings.ContainsAny(f.Path, "\\\x00") {
			return false
		}
		if j.Engine == "postgres" && f.Path != dumpFile || j.Engine == "clickhouse" && !strings.HasPrefix(f.Path, "native/") {
			return false
		}
		used[f.Path] = true
		total += sz
	}
	return total == a.Size && total > 0 && (j.Engine != "clickhouse" || used["native/.backup"])
}

type task struct {
	j   Job
	s   *store
	db  *sql.DB
	tmp string
	ctx context.Context
}

func (t task) prefix() string { return t.s.Prefix + "/" + t.j.ID + "/" }
func (t task) root(id string) string {
	if id == "" {
		return ""
	}
	return t.prefix() + id + "/"
}
func (t task) verify(a Archive) error {
	for _, file := range a.Files {
		got, e := t.s.digest(t.ctx, t.root(a.ID), file.Path, nil)
		if e != nil {
			return e
		}
		if got != file {
			return errors.New("archive checksum mismatch")
		}
	}
	return nil
}
func (t task) newArchive(mode string) Archive {
	now := time.Now().UTC()
	return Archive{ID: fmt.Sprintf("%s-%s-%x", now.Format(stamp), mode, random8()), Job: t.j.ID, Engine: t.j.Engine, Database: t.j.Database, Time: now}
}
func random8() []byte { var b [8]byte; rand.Read(b[:]); return b[:] }
func (t task) backup(mode string) (Archive, error) {
	a := t.newArchive(mode)
	if mode == "diff" {
		if t.j.Engine != "clickhouse" {
			return a, errors.New("only ClickHouse supports differential backups")
		}
		items, e := t.scan()
		if e != nil {
			return a, e
		}
		for _, id := range keys(items) {
			v := items[id]
			if v.Base == "" && !v.Recovered {
				a.Base = id
			}
		}
		if a.Base == "" {
			return a, errors.New("create a full ClickHouse backup first")
		}
		if e = t.verify(items[a.Base]); e != nil {
			return a, fmt.Errorf("base verification: %w", e)
		}
	}
	root := t.root(a.ID)
	if t.j.Engine == "postgres" {
		file, e := t.j.dump(t.ctx, t.s, root, t.tmp)
		if e != nil {
			return a, e
		}
		a.Files = []File{file}
	} else {
		if e := t.j.native(t.ctx, t.s, root, t.root(a.Base), ""); e != nil {
			return a, e
		}
		files, e := t.s.nativeFiles(t.ctx, root)
		if e != nil {
			return a, e
		}
		a.Files = files
	}
	for _, f := range a.Files {
		a.Size += f.Size
	}
	if a.Size == 0 {
		return a, errors.New("empty backup")
	}
	raw, e := json.Marshal(a)
	if e != nil {
		return a, e
	}
	if e = t.s.writeChecked(t.ctx, root+"manifest.json", raw); e != nil {
		return a, e
	}
	_, e = t.db.Exec("INSERT OR REPLACE INTO archives(job,id,body) VALUES(?,?,?)", a.Job, a.ID, raw)
	if e != nil {
		return a, e
	}
	if mode == "full" && t.j.Days > 0 {
		if e = t.prune(a); e != nil {
			return a, fmt.Errorf("backup saved, retention blocked: %w", e)
		}
	}
	return a, nil
}

// Only canonical, self-contained full archives may be recovered without a sidecar.
// Recovery never upgrades these candidates to retention anchors or deletion targets.
func (t task) recoverFull(id string, entries map[string]int64) (Archive, error) {
	a := Archive{ID: id, Recovered: true, Job: t.j.ID, Engine: t.j.Engine, Database: t.j.Database}
	if !strings.Contains(id, "-full-") {
		return a, errors.New("missing incremental manifest")
	}
	var e error
	a.Time, e = time.Parse(stamp, strings.Split(id, "-")[0])
	if e != nil {
		return a, e
	}
	var cached []byte
	if t.db.QueryRow("SELECT body FROM archives WHERE job=? AND id=?", t.j.ID, id).Scan(&cached) == nil {
		var v Archive
		if json.Unmarshal(cached, &v) == nil && v.valid(t.j, id, entries) {
			v.Recovered = true
			return v, nil
		}
	}
	root := t.root(id)
	if t.j.Engine == "postgres" {
		if len(entries) != 1 || entries[dumpFile] == 0 {
			return a, errors.New("incomplete PostgreSQL archive")
		}
		f, e := t.j.readPG(t.ctx, t.s, root, t.tmp, "", nil)
		if e != nil {
			return a, e
		}
		a.Files = []File{f}
	} else {
		if entries["native/.backup"] == 0 {
			return a, errors.New("missing native ClickHouse descriptor")
		}
		data, e := t.s.bytes(t.ctx, root+"native/.backup")
		if e != nil || bytes.Contains(bytes.ToLower(data), []byte("base_backup")) {
			return a, errors.New("cannot establish standalone ClickHouse backup")
		}
		a.Files, e = t.s.nativeFiles(t.ctx, root)
		if e != nil {
			return a, e
		}
	}
	for _, f := range a.Files {
		a.Size += f.Size
	}
	return a, nil
}

// Complete the entire listing before modifying the catalog. Incomplete groups
// disable cleanup, but do not prevent restoration of other healthy archives.
func (t task) scan() (map[string]Archive, error) {
	listing, e := t.s.list(t.ctx, t.prefix())
	if e != nil {
		return nil, e
	}
	groups := map[string]map[string]int64{}
	for k, n := range listing {
		id, rel, ok := strings.Cut(strings.TrimPrefix(k, t.prefix()), "/")
		if !ok || !archiveName.MatchString(id) {
			continue
		}
		if groups[id] == nil {
			groups[id] = map[string]int64{}
		}
		groups[id][rel] = n
	}
	items := map[string]Archive{}
	var problem error
	for _, id := range keys(groups) {
		var a Archive
		files := groups[id]
		if _, ok := files["manifest.json"]; ok {
			raw, err := t.s.bytes(t.ctx, t.root(id)+"manifest.json")
			if err != nil {
				return nil, err
			}
			delete(files, "manifest.json")
			if json.Unmarshal(raw, &a) != nil || a.Recovered || !a.valid(t.j, id, files) {
				problem = errors.New("incomplete or invalid manifest")
				continue
			}
		} else {
			var err error
			a, err = t.recoverFull(id, files)
			if err != nil || !a.valid(t.j, id, files) {
				problem = errors.New("unverified archive without manifest")
				continue
			}
		}
		items[id] = a
	}
	for _, a := range items {
		if a.Base != "" {
			if _, ok := items[a.Base]; !ok {
				problem = errors.New("missing base archive")
			}
		}
	}
	tx, e := t.db.BeginTx(t.ctx, nil)
	if e != nil {
		return nil, e
	}
	defer tx.Rollback()
	// Do not discard catalog entries on an empty or partial LIST.
	rows, e := tx.Query("SELECT id FROM archives WHERE job=?", t.j.ID)
	if e != nil {
		return nil, e
	}
	for rows.Next() {
		var id string
		if e = rows.Scan(&id); e != nil {
			rows.Close()
			return nil, e
		}
		if _, ok := items[id]; !ok {
			problem = errors.New("catalog and storage disagree")
		}
	}
	rows.Close()
	if e = rows.Err(); e != nil {
		return nil, e
	}
	for id, a := range items {
		raw, _ := json.Marshal(a)
		if _, e = tx.Exec("INSERT OR REPLACE INTO archives(job,id,body) VALUES(?,?,?)", t.j.ID, id, raw); e != nil {
			return nil, e
		}
	}
	if e = tx.Commit(); e != nil {
		return nil, e
	}
	return items, problem
}
func (t task) restore(id, target string) error {
	if !dbName.MatchString(target) || t.j.Database == target {
		return errors.New("new database name required")
	}
	items, e := t.scan()
	a, ok := items[id]
	if !ok {
		if e != nil {
			return e
		}
		return errors.New("archive not found")
	}
	if t.j.Engine == "postgres" {
		_, e = t.j.readPG(t.ctx, t.s, t.root(id), t.tmp, target, &a.Files[0])
		return e
	}
	if a.Base != "" {
		b, ok := items[a.Base]
		if !ok {
			return errors.New("base archive missing")
		}
		if e = t.verify(b); e != nil {
			return e
		}
	}
	if e = t.verify(a); e != nil {
		return e
	}
	return t.j.native(t.ctx, t.s, t.root(id), t.root(a.Base), target)
}
func expired(items map[string]Archive, latest Archive, j Job) []string {
	ids := keys(items)
	if j.Days <= 0 || j.Keep < 1 || len(ids) <= j.Keep || ids[len(ids)-1] != latest.ID || latest.Recovered || latest.Base != "" {
		return nil
	}
	cutoff := latest.Time.AddDate(0, 0, -j.Days)
	protect := map[string]bool{latest.ID: true}
	var remove []string
	// Dependents are newer than their base. Visit them first and protect all
	// ancestors of a retained snapshot, regardless of age.
	for i := len(ids) - 1; i >= 0; i-- {
		id := ids[i]
		v := items[id]
		if i >= len(ids)-j.Keep || v.Recovered || !v.Time.Before(cutoff) || protect[id] {
			protect[v.Base] = true
			continue
		}
		remove = append(remove, id)
	}
	return remove
}
func (t task) prune(latest Archive) error {
	items, e := t.scan()
	if e != nil {
		return e
	}
	got, ok := items[latest.ID]
	if !ok || got.Recovered || got.Base != "" {
		return errors.New("new full backup not visible")
	}
	ids := expired(items, got, t.j)
	if len(ids) == 0 {
		return nil
	}
	if e = t.verify(latest); e != nil {
		return e
	}
	for _, id := range ids {
		a := items[id]
		for _, f := range a.Files {
			if e = t.s.remove(t.ctx, t.root(id)+f.Path); e != nil {
				return e
			}
		}
		if e = t.s.remove(t.ctx, t.root(id)+"manifest.json"); e != nil {
			return e
		}
		if _, e = t.db.Exec("DELETE FROM archives WHERE job=? AND id=?", a.Job, id); e != nil {
			return e
		}
	}
	return nil
}
