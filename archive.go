package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/zstd"
	"io"
	"os"
	"path/filepath"
	"time"
)

type archivedEvent struct {
	Sequence int64
	At       int64
	Chain    string
	Kind     string
	ID       string
	Detail   string
}

// A separate read transaction leaves the live writer free during compression.
// Rotate only complete UTC days. Retain the raw journal for a further day.
func (p *processor) archive(now time.Time) error {
	dir := filepath.Join(p.dir, "archive")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	cutoff := now.UTC().Add(-5 * time.Minute).Truncate(24 * time.Hour).UnixMilli()
	db, err := database(filepath.Join(p.dir, "processor.sqlite"), true)
	if err != nil {
		return err
	}
	defer db.Close()
	for {
		var first int64
		if err = db.QueryRow("SELECT coalesce(min(at),0) FROM events WHERE at<? AND at>=coalesce((SELECT max(end_ms) FROM archives),0)", cutoff).Scan(&first); err != nil {
			return err
		}
		if first == 0 {
			break
		}
		start := time.UnixMilli(first).UTC().Truncate(24 * time.Hour)
		end := start.Add(24 * time.Hour).UnixMilli()
		name := start.Format("2006-01-02") + ".parquet"
		dest := filepath.Join(dir, name)
		if _, e := os.Stat(dest); e == nil {
			return fmt.Errorf("archive already exists without manifest: %s", name)
		}
		tmp, e := os.CreateTemp(dir, ".archive-*")
		if e != nil {
			return e
		}
		rows, e := db.Query("SELECT seq,at,chain,kind,id,detail FROM events WHERE at>=? AND at<? ORDER BY at", start.UnixMilli(), end)
		if e != nil {
			tmp.Close()
			os.Remove(tmp.Name())
			return e
		}
		write := func() (int64, string, error) {
			defer rows.Close()
			defer tmp.Close()
			hash := sha256.New()
			writer := parquet.NewGenericWriter[archivedEvent](io.MultiWriter(tmp, hash), parquet.Compression(&zstd.Codec{}), parquet.MaxRowsPerRowGroup(4096))
			var count int64
			var row [1]archivedEvent
			r := &row[0]
			for rows.Next() {
				if err := rows.Scan(&r.Sequence, &r.At, &r.Chain, &r.Kind, &r.ID, &r.Detail); err != nil {
					return 0, "", err
				}
				if _, err := writer.Write(row[:]); err != nil {
					return 0, "", err
				}
				count++
			}
			if err := rows.Err(); err != nil {
				return 0, "", err
			}
			if err := writer.Close(); err != nil {
				return 0, "", err
			}
			if err := tmp.Sync(); err != nil {
				return 0, "", err
			}
			info, err := tmp.Stat()
			if err != nil {
				return 0, "", err
			}
			file, err := parquet.OpenFile(tmp, info.Size())
			if err != nil {
				return 0, "", err
			}
			if file.NumRows() != count {
				return 0, "", errors.New("incomplete archive")
			}
			return count, hex.EncodeToString(hash.Sum(nil)), nil
		}
		n, digest, e := write()
		if e == nil {
			e = os.Link(tmp.Name(), dest)
		}
		os.Remove(tmp.Name())
		if e != nil {
			return e
		}
		if _, e = p.db.Exec("INSERT INTO archives VALUES(?,?,?,?,?)", start.UnixMilli(), end, name, digest, n); e != nil {
			return e
		}
	}
	// Re-read each saved file and check the row count before pruning.
	manifest, err := db.Query("SELECT start_ms,end_ms,filename,sha256,rows FROM archives WHERE end_ms<=? AND EXISTS(SELECT 1 FROM events WHERE at>=start_ms AND at<end_ms)", cutoff-86400000)
	if err != nil {
		return err
	}
	defer manifest.Close()
	for manifest.Next() {
		var start, end, count int64
		var name, digest string
		if err = manifest.Scan(&start, &end, &name, &digest, &count); err != nil {
			return err
		}
		f, e := os.Open(filepath.Join(dir, filepath.Base(name)))
		if e != nil {
			return e
		}
		h := sha256.New()
		_, e = io.Copy(h, f)
		f.Close()
		if e != nil {
			return e
		}
		if hex.EncodeToString(h.Sum(nil)) != digest {
			return errors.New("archive checksum mismatch; journal retained")
		}
		var n int64
		if e = p.db.QueryRow("SELECT count(*) FROM events WHERE at>=? AND at<?", start, end).Scan(&n); e != nil {
			return e
		}
		if n != count {
			return errors.New("archive row count changed; journal retained")
		}
		if _, e = p.db.Exec("DELETE FROM events WHERE at>=? AND at<?", start, end); e != nil {
			return e
		}
	}
	return manifest.Err()
}
