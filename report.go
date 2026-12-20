package main

import (
	"encoding/json"
	"io"
	"time"
)

// Scan in short windows so a long report neither pins a day's WAL nor
// retains a day's transaction hashes. Read arrival batches before blocks
// since a batch may have committed after the corresponding block.
func coverageHistory(path string, now time.Time, out io.Writer) error {
	db, err := database(path, true)
	if err != nil {
		return err
	}
	defer db.Close()
	end := now.Add(-15 * time.Second).UnixMilli()
	start := end - 86400000
	report := struct {
		From         int64 `json:"fromMs"`
		To           int64 `json:"toMs"`
		Blocks       int   `json:"comparedBlocks"`
		Excluded     int   `json:"skippedBlocks"`
		Total        int   `json:"transactions"`
		Primary      int   `json:"publicNodeEarly"`
		City         int   `json:"txCityEarly"`
		Extra        int   `json:"additionalTxCityEarly"`
		First        int   `json:"txCityFasterOnShared"`
		Puddle       int   `json:"puddleEarly"`
		PuddleExtra  int   `json:"additionalPuddleEarly"`
		PuddleShared int   `json:"puddleSharedEarly"`
		PuddleFirst  int   `json:"puddleFirstOnShared"`
		PuddleBlocks int   `json:"blocksWithPuddle"`
		Combined     int   `json:"combinedEarly"`
	}{}
	for left := start; left < end; left += 900000 {
		right := left + 900000
		times := map[string]observationTimes{}
		rows, e := db.Query("SELECT detail FROM events WHERE at>=? AND at<? AND chain='eth' AND kind='arrivals'", left-900000, right+15000)
		if e != nil {
			return e
		}
		for rows.Next() {
			var raw []byte
			var batch []arrival
			if e = rows.Scan(&raw); e == nil {
				e = json.Unmarshal(raw, &batch)
			}
			if e != nil {
				rows.Close()
				return e
			}
			for _, a := range batch {
				t := times[a.ID]
				if a.Source == "puddle" {
					if t.puddle == 0 || a.At < t.puddle {
						t.puddle = a.At
					}
				} else if a.Source == "txcity" {
					if t.city == 0 || a.At < t.city {
						t.city = a.At
					}
				} else if a.Source == "" || a.Source == "publicnode" {
					if t.public == 0 || a.At < t.public {
						t.public = a.At
					}
				}
				times[a.ID] = t
			}
		}
		if e = rows.Err(); e != nil {
			return e
		}
		blocks, e := db.Query("SELECT detail FROM events WHERE chain='eth' AND at>=? AND at<? AND kind='block' ORDER BY at", left, right)
		if e != nil {
			return e
		}
		for blocks.Next() {
			var raw []byte
			var b struct {
				Time int64
				IDs  []string
			}
			if e = blocks.Scan(&raw); e == nil {
				e = json.Unmarshal(raw, &b)
			}
			if e != nil {
				blocks.Close()
				return e
			}
			cutoff := b.Time * 1000
			public, city, puddle := false, false, false
			for _, t := range times {
				public = public || t.public >= cutoff-60000 && t.public < cutoff
				city = city || t.city >= cutoff-60000 && t.city < cutoff
				puddle = puddle || t.puddle >= cutoff-60000 && t.puddle < cutoff
				if public && city && puddle {
					break
				}
			}
			if !public || (!city && !puddle) {
				report.Excluded++
				continue
			}
			if report.From == 0 {
				report.From = cutoff
			}
			report.To = cutoff
			report.Blocks++
			if puddle {
				report.PuddleBlocks++
			}
			for _, id := range b.IDs {
				t := times[id]
				pn := t.public >= cutoff-900000 && t.public < cutoff
				tc := t.city >= cutoff-900000 && t.city < cutoff
				report.Total++
				if pn {
					report.Primary++
				}
				if tc {
					report.City++
					if !pn {
						report.Extra++
					} else if t.city < t.public {
						report.First++
					}
				}
				pd := t.puddle >= cutoff-900000 && t.puddle < cutoff
				if pd {
					report.Puddle++
					if !pn && !tc {
						report.PuddleExtra++
					} else {
						report.PuddleShared++
						if (!pn || t.puddle < t.public) && (!tc || t.puddle < t.city) {
							report.PuddleFirst++
						}
					}
				}
				if pn || tc || pd {
					report.Combined++
				}
			}
		}
		if e = blocks.Err(); e != nil {
			return e
		}
	}
	return json.NewEncoder(out).Encode(report)
}
