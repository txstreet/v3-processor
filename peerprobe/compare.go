package main

import (
	"database/sql"
	"encoding/json"
	"sort"

	"github.com/ethereum/go-ethereum/common"
)

type comparison struct {
	Blocks     int    `json:"comparedBlocks"`
	Skipped    int    `json:"skippedBlocks"`
	Total      int    `json:"transactions"`
	Public     int    `json:"publicNodeEarly"`
	City       int    `json:"txCityEarly"`
	CityBlocks int    `json:"blocksWithCityActivity"`
	Baseline   int    `json:"existingEarly"`
	Hash       int    `json:"peerHashEarly"`
	Signed     int    `json:"peerSignedEarly"`
	Added      int    `json:"additionalSignedEarly"`
	Combined   int    `json:"combinedEarly"`
	Shared     int    `json:"sharedEarly"`
	Faster     int    `json:"peerFasterOnShared"`
	Lead       *int64 `json:"medianPeerLeadMs"`
}

type arrival struct {
	ID, Source string
	At         int64
}
type block struct {
	Time int64
	IDs  []string
}
type feeds struct{ public, city, puddle int64 }

func earliest(a, b int64) int64 {
	if a == 0 || b != 0 && b < a {
		return b
	}
	return a
}

func compare(db *sql.DB, seen map[common.Hash]observation, start, end int64) (comparison, error) {
	var c comparison
	var blocks []block
	baseline := make(map[string]feeds)
	// A peer can announce its initial pool on connect. Do not credit it
	// for transactions the processor had already observed before startup.
	history := start - 15*60*1000
	rows, err := db.Query("SELECT kind,detail FROM events WHERE chain='eth' AND at>=? AND at<=? AND kind IN ('block','arrivals') ORDER BY seq", history, end+15000)
	if err != nil {
		return c, err
	}
	defer rows.Close()
	for rows.Next() {
		var kind string
		var raw []byte
		if err = rows.Scan(&kind, &raw); err != nil {
			return c, err
		}
		if kind == "block" {
			var b block
			if err = json.Unmarshal(raw, &b); err != nil {
				return c, err
			}
			blocks = append(blocks, b)
			continue
		}
		var batch []arrival
		if err = json.Unmarshal(raw, &batch); err != nil {
			return c, err
		}
		for _, a := range batch {
			if a.At < history || a.At >= end {
				continue
			}
			f := baseline[a.ID]
			switch a.Source {
			case "", "publicnode":
				f.public = earliest(f.public, a.At)
			case "puddle":
				f.puddle = earliest(f.puddle, a.At)
			case "txcity":
				f.city = earliest(f.city, a.At)
			default:
				continue
			}
			baseline[a.ID] = f
		}
	}
	if err = rows.Err(); err != nil {
		return c, err
	}
	var leads []int64
	var firstBody int64
	for _, o := range seen {
		firstBody = earliest(firstBody, o.body)
	}
	for _, b := range blocks {
		cutoff := b.Time * 1000
		if cutoff < start || cutoff > end {
			continue
		}
		// Require a warm peer feed and recent activity from each side. TxCity
		// is optional and contributes only where the processor actually saw it.
		recent := func(t int64) bool { return t >= start && t >= cutoff-60000 && t < cutoff }
		peer, pn, tc := false, false, false
		for _, o := range seen {
			if recent(o.body) {
				peer = true
				break
			}
		}
		for _, f := range baseline {
			pn = pn || recent(f.public)
			tc = tc || recent(f.city)
			if pn && tc {
				break
			}
		}
		if !peer || !pn || cutoff < firstBody+12000 {
			c.Skipped++
			continue
		}
		c.Blocks++
		if tc {
			c.CityBlocks++
		}
		early := func(t int64) bool { return t > 0 && t >= history && t < cutoff }
		for _, id := range b.IDs {
			c.Total++
			f := baseline[id]
			o := seen[common.HexToHash(id)]
			existing := earliest(earliest(f.public, f.city), f.puddle)
			if early(f.public) {
				c.Public++
			}
			if early(f.city) {
				c.City++
			}
			if early(existing) {
				c.Baseline++
			}
			if early(o.first) {
				c.Hash++
			}
			if early(o.body) {
				c.Signed++
				if !early(existing) {
					c.Added++
				} else {
					c.Shared++
					leads = append(leads, existing-o.body)
					if o.body < existing {
						c.Faster++
					}
				}
			}
		}
	}
	c.Combined = c.Baseline + c.Added
	if len(leads) > 0 {
		sort.Slice(leads, func(i, j int) bool { return leads[i] < leads[j] })
		mid := (leads[(len(leads)-1)/2] + leads[len(leads)/2]) / 2
		c.Lead = &mid
	}
	return c, nil
}
