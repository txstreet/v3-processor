package main

import (
	"encoding/json"
	"log"
	"time"
)

// Keep the socket observation separate from validated membership. A quick
// inclusion can otherwise happen entirely between inventory samples.
type arrival struct {
	Source string `json:"source,omitempty"`
	At     int64  `json:"at"`
	ID     string `json:"id"`
	From   string `json:"from,omitempty"`
	Nonce  uint64 `json:"nonce,omitempty"`
}

func (h *poolHub) arrival(a arrival) {
	if h.incoming != nil {
		name := "mempool.space"
		if h.eth {
			name = "PublicNode"
			switch a.Source {
			case "puddle":
				name = "Puddle"
			case "txcity":
				name = "TxCity"
			}
		}
		event(name)
		h.incoming <- a
	}
}
func (p *processor) watch(h *poolHub, chain string, stop <-chan struct{}, done chan<- struct{}) {
	defer func() { done <- struct{}{} }()
	batch := make([]arrival, 0, 512)
	flush := func() bool {
		if len(batch) == 0 {
			return true
		}
		data, err := json.Marshal(batch)
		if err == nil {
			_, err = p.db.Exec("INSERT INTO events(at,chain,kind,id,detail) VALUES(?,?, 'arrivals','',?)", time.Now().UnixMilli(), chain, string(data))
		}
		if err != nil {
			log.Println("arrival write failed:", err)
			return false
		}
		batch = batch[:0]
		return true
	}
	clock := time.NewTicker(time.Second)
	defer clock.Stop()
	for {
		select {
		case a := <-h.incoming:
			batch = append(batch, a)
			if len(batch) >= 512 {
				for !flush() {
					select {
					case <-stop:
						return
					case <-clock.C:
					}
				}
			}
		case <-clock.C:
			flush()
		case <-stop:
			for n := len(h.incoming); n > 0; n-- {
				batch = append(batch, <-h.incoming)
			}
			flush()
			return
		}
	}
}
