package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/robfig/cron/v3"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

type Storage struct {
	Endpoint string `json:"endpoint"`
	Region   string `json:"region"`
	Bucket   string `json:"bucket"`
	Prefix   string `json:"prefix"`
	Access   string `json:"accessKey"`
	Secret   string `json:"secretKey,omitempty"`
}
type Job struct {
	ID       string `json:"id"`
	Engine   string `json:"engine"`
	Host     string `json:"host"`
	Port     int    `json:"port,omitempty"`
	Database string `json:"database"`
	User     string `json:"user"`
	Password string `json:"password,omitempty"`
	SSLMode  string `json:"sslMode,omitempty"`
	Full     string `json:"fullSchedule,omitempty"`
	Diff     string `json:"diffSchedule,omitempty"`
	Days     int    `json:"retentionDays"`
	Keep     int    `json:"keepLast"`
}
type Config struct {
	Storage Storage `json:"storage"`
	Jobs    []Job   `json:"jobs"`
}

var dbName = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_]{0,62}$")
var name = regexp.MustCompile("^[a-z][a-z0-9_-]{0,49}$")
var folder = regexp.MustCompile("^[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*$")
var bucket = regexp.MustCompile("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")

func endpoint(raw string) bool {
	u, e := url.Parse(raw)
	return e == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && u.User == nil && u.RawQuery == "" && u.Fragment == "" && u.Path == ""
}
func (c Config) find(id string) (Job, bool) {
	for _, j := range c.Jobs {
		if j.ID == id {
			return j, true
		}
	}
	return Job{}, false
}
func (c Config) public() Config {
	c.Storage.Secret = ""
	c.Jobs = append([]Job{}, c.Jobs...)
	for i := range c.Jobs {
		c.Jobs[i].Password = ""
	}
	return c
}
func (c *Config) validate(prev Config) error {
	s := &c.Storage
	s.Endpoint = strings.TrimSuffix(s.Endpoint, "/")
	if s.Region == "" {
		s.Region = "us-east-1"
	}
	if s.Prefix == "" {
		s.Prefix = "archives"
	}
	if s.Secret == "" && s.Endpoint == prev.Storage.Endpoint && s.Access == prev.Storage.Access {
		s.Secret = prev.Storage.Secret
	}
	if !endpoint(s.Endpoint) || !bucket.MatchString(s.Bucket) || !folder.MatchString(s.Prefix) || s.Secret == "" || s.Access == "" || strings.ContainsAny(s.Secret+s.Access, "\r\n\x00") {
		return errors.New("invalid storage destination or credentials")
	}
	seen := map[string]bool{}
	for i := range c.Jobs {
		j := &c.Jobs[i]
		if !name.MatchString(j.ID) || seen[j.ID] || !dbName.MatchString(j.Database) || j.User == "" || j.Host == "" || strings.ContainsAny(j.Password+j.User+j.Host, "\r\n\x00") {
			return errors.New("invalid job identity, database or credentials")
		}
		seen[j.ID] = true
		switch j.Engine {
		case "postgres":
			if j.Diff != "" {
				return errors.New("diffSchedule requires clickhouse")
			}
			if j.Port == 0 {
				j.Port = 5432
			}
			if j.Port < 1 || j.Port > 65535 || strings.HasPrefix(j.Host, "-") {
				return errors.New("invalid PostgreSQL host or port")
			}
			switch j.SSLMode {
			case "":
				j.SSLMode = "prefer"
			case "disable", "prefer", "require", "verify-ca", "verify-full":
			default:
				return errors.New("invalid sslMode")
			}
		case "clickhouse":
			j.Host = strings.TrimSuffix(j.Host, "/")
			if !endpoint(j.Host) || j.Port != 0 {
				return errors.New("clickhouse host must include scheme and port")
			}
		default:
			return errors.New("engine must be postgres or clickhouse")
		}
		if j.Password == "" {
			if p, ok := prev.find(j.ID); ok && p.Engine == j.Engine && p.User == j.User && p.Host == j.Host && p.Port == j.Port {
				j.Password = p.Password
			}
		}
		if j.Keep == 0 {
			j.Keep = 1
		}
		if j.Days < 0 || j.Days > 36500 || j.Keep < 1 {
			return errors.New("invalid retention policy")
		}
		for _, v := range []string{j.Full, j.Diff} {
			if v != "" {
				if _, e := cron.ParseStandard(v); e != nil || len(strings.Fields(v)) != 5 {
					return fmt.Errorf("invalid UTC cron for %s", j.ID)
				}
			}
		}
	}
	return nil
}
func decode(r io.Reader, d any) error {
	x := json.NewDecoder(r)
	x.DisallowUnknownFields()
	if e := x.Decode(d); e != nil || x.Decode(new(any)) != io.EOF {
		return errors.New("invalid JSON")
	}
	return nil
}
func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func loadConfig(dir string) (Config, error) {
	var c Config
	f, e := os.Open(filepath.Join(dir, "config.json"))
	if errors.Is(e, os.ErrNotExist) {
		if e = decode(strings.NewReader(env("BACKUP_CONFIG_JSON", "{}")), &c); e != nil {
			return c, e
		}
		s := &c.Storage
		s.Endpoint = env("S3_ENDPOINT", s.Endpoint)
		s.Bucket = env("S3_BUCKET", s.Bucket)
		s.Region = env("S3_REGION", s.Region)
		s.Prefix = env("S3_PREFIX", s.Prefix)
		s.Access = env("S3_ACCESS_KEY", s.Access)
		s.Secret = env("S3_SECRET_KEY", s.Secret)
		if *s == (Storage{}) && len(c.Jobs) == 0 {
			return c, nil
		}
	} else if e != nil {
		return c, e
	} else {
		defer f.Close()
		if e = decode(f, &c); e != nil {
			return c, e
		}
	}
	return c, c.validate(Config{})
}
func saveConfig(dir string, c Config) error {
	f, e := os.CreateTemp(dir, "config-*")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	if e = json.NewEncoder(f).Encode(c); e == nil {
		e = f.Sync()
	}
	ce := f.Close()
	if e != nil {
		return e
	}
	if ce != nil {
		return ce
	}
	return os.Rename(f.Name(), filepath.Join(dir, "config.json"))
}
