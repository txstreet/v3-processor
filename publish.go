package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// Only the offline CLI writes registry data. The service account has read
// access to this file and no permission to replace it.
func installReview(path string, input io.Reader) (int64, error) {
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return 0, err
	}
	lock.Close()
	defer os.Remove(path + ".lock")
	body, err := io.ReadAll(io.LimitReader(input, (1<<20)+1024))
	if err != nil {
		return 0, err
	}
	var req struct {
		Base     int64           `json:"base"`
		Release  json.RawMessage `json:"release"`
		Rollback bool            `json:"rollback"`
	}
	if err = json.Unmarshal(body, &req); err != nil {
		return 0, err
	}
	prior, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		prior = newReviewStore("", newProjectIndex()).payload
	} else if err != nil {
		return 0, err
	}
	old, err := decodeReview(prior)
	if err != nil {
		return 0, err
	}
	if old.Revision != req.Base {
		return 0, errors.New("live registry changed since review")
	}
	if req.Rollback {
		req.Release, err = os.ReadFile(path + ".previous")
		if err != nil {
			return 0, err
		}
	}
	next, err := decodeReview(req.Release)
	if err != nil {
		return 0, err
	}
	if req.Rollback {
		next.Revision = max(time.Now().UnixMilli(), old.Revision+1)
	} else {
		if next.Revision <= old.Revision {
			return 0, errors.New("stale revision")
		}
		for addr, row := range old.Entries {
			if next.Entries[addr].House != row.House {
				return 0, fmt.Errorf("removed or reassigned %s", addr)
			}
		}
		anchors := map[string]string{}
		for _, p := range next.Projects {
			anchors[p.ID] = p.Address
		}
		for _, p := range old.Projects {
			if anchors[p.ID] != p.Address {
				return 0, fmt.Errorf("changed anchor %s", p.ID)
			}
		}
	}
	release, err := json.Marshal(next)
	if err != nil {
		return 0, err
	}
	if _, err = decodeReview(release); err != nil {
		return 0, err
	}
	if err = atomicRegistry(path+".previous", prior); err != nil {
		return 0, err
	}
	if err = atomicRegistry(path, release); err != nil {
		return 0, err
	}
	return next.Revision, nil
}
func atomicRegistry(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".review-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Chmod(0644)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), path)
}
