package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

const dumpFile = "database.dump.zst"

func (j Job) pg(ctx context.Context, tool string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, tool, args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "PGHOST=" + j.Host, "PGPORT=" + strconv.Itoa(j.Port), "PGUSER=" + j.User, "PGPASSWORD=" + j.Password, "PGSSLMODE=" + j.SSLMode, "PGCONNECT_TIMEOUT=15"}
	return cmd
}

// Start the reader first and always reap both processes, including on broken pipes.
func pipeline(a, b *exec.Cmd) error {
	pipe, e := a.StdoutPipe()
	if e != nil {
		return e
	}
	b.Stdin = pipe
	if e = b.Start(); e != nil {
		pipe.Close()
		return fmt.Errorf("start %s: %w", b.Args[0], e)
	}
	pipe.Close()
	if e = a.Start(); e != nil {
		_ = b.Wait()
		return fmt.Errorf("start %s: %w", a.Args[0], e)
	}
	ea, eb := a.Wait(), b.Wait()
	if eb != nil {
		return fmt.Errorf("%s failed: %w", b.Args[0], eb)
	}
	if ea != nil {
		return fmt.Errorf("%s failed: %w", a.Args[0], ea)
	}
	return nil
}
func (j Job) dump(ctx context.Context, s *store, root, tmp string) (File, error) {
	f, e := os.CreateTemp(tmp, "dump-*")
	if e != nil {
		return File{}, e
	}
	defer os.Remove(f.Name())
	defer f.Close()
	dump := j.pg(ctx, "pg_dump", "-w", "-Fc", "-Z0", "-d", j.Database)
	compress := exec.CommandContext(ctx, "zstd", "-q", "-T1", "-c")
	compress.Stdout = f
	if e = pipeline(dump, compress); e != nil {
		return File{}, e
	}
	if e = f.Sync(); e != nil {
		return File{}, e
	}
	if _, e = f.Seek(0, 0); e != nil {
		return File{}, e
	}
	info, e := sum(dumpFile, f)
	if e != nil {
		return File{}, e
	}
	if e = validateDump(ctx, f.Name()); e != nil {
		return File{}, e
	}
	if e = s.upload(ctx, root+dumpFile, f, info.Size); e != nil {
		return File{}, e
	}
	got, e := s.digest(ctx, root, dumpFile, nil)
	if e != nil {
		return File{}, e
	}
	if got != info {
		return File{}, errors.New("remote PostgreSQL archive mismatch")
	}
	return info, nil
}
func validateDump(ctx context.Context, file string) error {
	if err := exec.CommandContext(ctx, "zstd", "-tq", file).Run(); err != nil {
		return errors.New("zstd integrity check failed")
	}
	// pg_restore -l reads only the archive header. Extracting SQL to the null
	// device traverses all entries, including payloads, without executing SQL.
	return pipeline(exec.CommandContext(ctx, "zstd", "-dcq", file), exec.CommandContext(ctx, "pg_restore", "-f", os.DevNull))
}
func (j Job) readPG(ctx context.Context, s *store, root, tmp, database string, want *File) (File, error) {
	f, e := os.CreateTemp(tmp, "restore-*")
	if e != nil {
		return File{}, e
	}
	defer os.Remove(f.Name())
	got, e := s.digest(ctx, root, dumpFile, f)
	closeErr := f.Close()
	if e != nil {
		return File{}, e
	}
	if closeErr != nil {
		return File{}, closeErr
	}
	if want != nil && got != *want {
		return File{}, errors.New("archive checksum mismatch")
	}
	if e = validateDump(ctx, f.Name()); e != nil {
		return File{}, e
	}
	if database == "" {
		return got, nil
	}
	if j.pg(ctx, "createdb", "-w", "-T", "template0", database).Run() != nil {
		return File{}, errors.New("cannot create new restore database (exists or insufficient rights)")
	}
	e = pipeline(exec.CommandContext(ctx, "zstd", "-dcq", f.Name()), j.pg(ctx, "pg_restore", "-w", "--exit-on-error", "--no-owner", "--no-acl", "-d", database))
	return got, e
}
func literal(s string) string {
	return "'" + strings.NewReplacer("\\", "\\\\", "'", "\\'", "\n", "\\n", "\r", "\\r").Replace(s) + "'"
}
func (s *store) location(root string) string {
	return "S3(" + literal(s.Endpoint+"/"+s.Bucket+"/"+root+"native/") + ", " + literal(s.Access) + ", " + literal(s.Secret) + ")"
}
func (j Job) query(ctx context.Context, sql string) (string, error) {
	req, e := http.NewRequestWithContext(ctx, "POST", j.Host+"/?wait_end_of_query=1&log_queries=0", strings.NewReader(sql))
	if e != nil {
		return "", errors.New("invalid ClickHouse endpoint")
	}
	req.SetBasicAuth(j.User, j.Password)
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, e := client.Do(req)
	if e != nil {
		return "", errors.New("ClickHouse connection failed")
	}
	defer res.Body.Close()
	b, e := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	if e != nil || res.StatusCode != 200 || res.Header.Get("X-ClickHouse-Exception-Code") != "" {
		return "", fmt.Errorf("ClickHouse HTTP %d, exception %s", res.StatusCode, res.Header.Get("X-ClickHouse-Exception-Code"))
	}
	return strings.TrimSpace(string(b)), nil
}
func (j Job) native(ctx context.Context, s *store, root, base, target string) error {
	status := "BACKUP_CREATED"
	sql := "BACKUP DATABASE `" + j.Database + "` TO " + s.location(root)
	if target != "" {
		if !dbName.MatchString(target) || target == j.Database {
			return errors.New("invalid restore target")
		}
		exists, e := j.query(ctx, "EXISTS DATABASE `"+target+"` FORMAT TabSeparated")
		if e != nil {
			return e
		}
		if exists != "0" {
			return errors.New("restore database already exists")
		}
		status = "RESTORED"
		sql = "RESTORE DATABASE `" + j.Database + "` AS `" + target + "` FROM " + s.location(root)
	}
	if base != "" {
		sql += " SETTINGS base_backup = " + s.location(base)
	}
	data, e := j.query(ctx, sql+" FORMAT JSONEachRow")
	if e != nil {
		return e
	}
	var result struct {
		Status string `json:"status"`
	}
	if json.Unmarshal([]byte(data), &result) != nil || result.Status != status {
		return errors.New("ClickHouse did not confirm " + status)
	}
	return nil
}
func (s *store) nativeFiles(ctx context.Context, root string) ([]File, error) {
	var files map[string]int64
	for i := 0; i < 4; i++ {
		var e error
		files, e = s.list(ctx, root+"native/")
		if e != nil {
			return nil, e
		}
		if files[root+"native/.backup"] > 0 {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	if files[root+"native/.backup"] == 0 {
		return nil, errors.New("ClickHouse .backup descriptor missing")
	}
	var out []File
	for _, k := range keys(files) {
		f, e := s.digest(ctx, root, strings.TrimPrefix(k, root), nil)
		if e != nil {
			return nil, e
		}
		if f.Size != files[k] {
			return nil, errors.New("ClickHouse part size mismatch")
		}
		out = append(out, f)
	}
	return out, nil
}
