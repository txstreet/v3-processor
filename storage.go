package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	_ "modernc.org/sqlite"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

type processor struct {
	db  *sql.DB
	dir string
}

const schema = `
CREATE TABLE IF NOT EXISTS samples(chain TEXT,at INTEGER,values_json TEXT NOT NULL,PRIMARY KEY(chain,at)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS active(chain TEXT,id TEXT,first_ms INTEGER NOT NULL,PRIMARY KEY(chain,id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER NOT NULL,chain TEXT NOT NULL,kind TEXT NOT NULL,id TEXT NOT NULL,detail TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS timeline ON events(at);
CREATE INDEX IF NOT EXISTS lookup ON events(chain,id,seq);
CREATE TABLE IF NOT EXISTS heads(chain TEXT PRIMARY KEY,hash TEXT,height INTEGER,at INTEGER);
CREATE TABLE IF NOT EXISTS projects(id TEXT PRIMARY KEY,entry TEXT NOT NULL,at INTEGER);
CREATE TABLE IF NOT EXISTS archives(start_ms INTEGER,end_ms INTEGER,filename TEXT UNIQUE,sha256 TEXT,rows INTEGER);
PRAGMA user_version=1;`

func database(path string, ro bool) (*sql.DB, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: filepath.ToSlash(abs)}
	q := url.Values{"_pragma": {"busy_timeout(5000)"}}
	if ro {
		q.Set("mode", "ro")
	} else {
		q.Add("_pragma", "synchronous(FULL)")
	}
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}
func openProcessor(dir string) (*processor, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	db, err := database(filepath.Join(dir, "processor.sqlite"), false)
	if err != nil {
		return nil, err
	}
	var version int
	var mode string
	if err = db.QueryRow("PRAGMA user_version").Scan(&version); err == nil && version > 1 {
		err = errors.New("newer schema, refusing downgrade")
	}
	if err == nil {
		err = db.QueryRow("PRAGMA journal_mode=WAL").Scan(&mode)
	}
	if err == nil && mode != "wal" {
		err = errors.New("WAL required")
	}
	if err == nil {
		_, err = db.Exec(schema)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return &processor{db, dir}, nil
}
func startup() (*processor, bool, error) {
	dir := os.Getenv("TXSTREET_DATA")
	if dir == "" {
		dir = "data"
	}
	if len(os.Args) > 1 {
		live := filepath.Join(dir, "processor.sqlite")
		switch os.Args[1] {
		case "coverage":
			return nil, true, coverageHistory(live, time.Now(), os.Stdout)
		case "backup":
			if len(os.Args) == 3 {
				return nil, true, copyVerified(live, os.Args[2])
			}
		case "restore":
			if len(os.Args) == 3 {
				if err := os.MkdirAll(dir, 0700); err != nil {
					return nil, true, err
				}
				return nil, true, copyVerified(os.Args[2], live)
			}
		case "verify":
			if len(os.Args) == 3 {
				return nil, true, verifyDB(os.Args[2])
			}
			return nil, true, verifyDB(live)
		case "archive":
			p, e := openProcessor(dir)
			if e != nil {
				return nil, true, e
			}
			defer p.db.Close()
			return nil, true, p.archive(time.Now())
		}
		return nil, true, errors.New("usage: processor [backup FILE | restore FILE | verify [FILE] | archive | coverage]")
	}
	if os.Getenv("TXSTREET_EPHEMERAL") == "1" {
		return nil, false, nil
	}
	p, e := openProcessor(dir)
	return p, false, e
}
func verifyDB(path string) error {
	db, e := database(path, true)
	if e != nil {
		return e
	}
	defer db.Close()
	var result string
	if e = db.QueryRow("PRAGMA integrity_check").Scan(&result); e != nil {
		return e
	}
	if result != "ok" {
		return fmt.Errorf("SQLite integrity check: %s", result)
	}
	var n int
	if e = db.QueryRow("SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('samples','active','events','heads','archives','projects')").Scan(&n); e != nil {
		return e
	}
	if n != 6 {
		return errors.New("incomplete processor database")
	}
	return nil
}

// Publish only a complete, independently checked copy. Never replace a live database.
func copyVerified(src, dst string) error {
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(dst + suffix); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("destination already exists or unavailable: %s", dst+suffix)
		}
	}
	db, err := database(src, true)
	if err != nil {
		return err
	}
	defer db.Close()
	file, err := os.CreateTemp(filepath.Dir(dst), ".snapshot-*")
	if err != nil {
		return err
	}
	tmp := file.Name()
	file.Close()
	defer os.Remove(tmp)
	defer os.Remove(tmp + "-wal")
	defer os.Remove(tmp + "-shm")
	if _, err = db.Exec("VACUUM INTO ?", tmp); err != nil {
		return err
	}
	if err = verifyDB(tmp); err != nil {
		return err
	}
	return os.Link(tmp, dst)
}
func (p *processor) maintain() {
	for {
		now := time.Now().UTC()
		if err := p.archive(now); err != nil {
			log.Println("archive failed:", err)
		}
		if err := p.compact(now); err != nil {
			log.Println("rollup failed:", err)
		}
		if err := p.daily(now); err != nil {
			log.Println("backup failed:", err)
		}
		time.Sleep(time.Hour)
	}
}
func (p *processor) daily(now time.Time) error {
	dir := filepath.Join(p.dir, "backups")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	dst := filepath.Join(dir, now.UTC().Format("2006-01-02")+".sqlite")
	if _, err := os.Stat(dst); err == nil {
		return nil
	}
	if err := copyVerified(filepath.Join(p.dir, "processor.sqlite"), dst); err != nil {
		return err
	}
	files, _ := filepath.Glob(filepath.Join(dir, "????-??-??.sqlite"))
	for _, file := range files {
		day, err := time.Parse("2006-01-02.sqlite", filepath.Base(file))
		if err == nil && day.Before(now.AddDate(0, 0, -7)) {
			if err = os.Remove(file); err != nil {
				return err
			}
		}
	}
	return nil
}
func (p *processor) restoreProjects(index *projectIndex) error {
	rows, err := p.db.Query("SELECT id,entry,at FROM projects ORDER BY at DESC LIMIT ?", projectLimit)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var raw []byte
		var at int64
		var c contract
		if err = rows.Scan(&id, &raw, &at); err != nil {
			return err
		}
		if err = json.Unmarshal(raw, &c); err != nil {
			return err
		}
		index.seen[id] = &candidate{entry: c, last: time.UnixMilli(at), changed: index.revision}
	}
	return rows.Err()
}
func (p *processor) saveProjects(index *projectIndex, since int64) (int64, error) {
	index.Lock()
	rev := index.revision
	updated := map[string]contract{}
	for id, c := range index.seen {
		if c.changed > since && c.entry.Name != "" {
			updated[id] = c.entry
		}
	}
	index.Unlock()
	if len(updated) == 0 {
		return rev, nil
	}
	tx, err := p.db.BeginTx(context.Background(), nil)
	if err != nil {
		return since, err
	}
	defer tx.Rollback()
	for id, c := range updated {
		raw, e := json.Marshal(c)
		if e != nil {
			return since, e
		}
		if _, e = tx.Exec("INSERT OR REPLACE INTO projects VALUES(?,?,?)", id, string(raw), time.Now().UnixMilli()); e != nil {
			return since, e
		}
	}
	return rev, tx.Commit()
}

// Keep the last real reading per interval. Preserve gaps across outages.
func (p *processor) compact(now time.Time) error {
	for _, chain := range []string{"eth", "btc", "ltc"} {
		for _, rule := range []struct {
			days int
			step int64
		}{{1, 60000}, {30, 900000}, {365, 3600000}} {
			until := now.UTC().AddDate(0, 0, -rule.days).UnixMilli() / rule.step * rule.step
			_, err := p.db.Exec("DELETE FROM samples WHERE chain=? AND at<? AND at NOT IN (SELECT max(at) FROM samples WHERE chain=? AND at<? GROUP BY at/?)", chain, until, chain, until, rule.step)
			if err != nil {
				return err
			}
		}
	}
	return nil
}
