package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// BCH sizes and fees are serialized bytes and sat/B. 32 MB is a visual
// forecast reference, not a claim about the current adaptive consensus limit.
const bchReference = 32000000
const bchMain = `accepted_by:{node:{name:{_eq:"graph-mainnet"}}}`
const cashCore = `hash size_bytes fee_satoshis output_value_satoshis is_coinbase `
const bchFields = cashCore + `outputs(order_by:{output_index:asc}){token_category locking_bytecode value_satoshis} inputs(order_by:{input_index:asc}){outpoint_transaction_hash unlocking_bytecode outpoint{locking_bytecode token_category}}`
const cashDetailOutput = `value_satoshis locking_bytecode token_category fungible_token_amount nonfungible_token_capability nonfungible_token_commitment`

// Restrict output spends to this node's accepted chain or current pool.
const cashSpends = ` spent_by(where:{transaction:{_or:[{block_inclusions:{block:{accepted_by:{node:{name:{_eq:"graph-mainnet"}}}}}},{node_validations:{node:{name:{_eq:"graph-mainnet"}}}}]}}){input_index transaction{hash}}`
const cashDetail = cashCore + `version locktime input_count output_count outputs(order_by:{output_index:asc}){output_index ` + cashDetailOutput + cashSpends + `} inputs(order_by:{input_index:asc}){input_index sequence_number outpoint_transaction_hash outpoint_index unlocking_bytecode outpoint{` + cashDetailOutput + `}}`

var badBCH = errors.New("incomplete Bitcoin Cash response")

type cashTx struct {
	Hash        string
	Size        int    `json:"size_bytes,string"`
	Fee         uint64 `json:"fee_satoshis,string"`
	Value       string `json:"output_value_satoshis"`
	Coinbase    bool   `json:"is_coinbase"`
	Outputs     []cashOutput
	Inputs      []cashInput
	Version     int    `json:"version,string"`
	Locktime    uint32 `json:"locktime,string"`
	InputCount  int    `json:"input_count,string"`
	OutputCount int    `json:"output_count,string"`
}
type cashRow struct {
	Index       int `json:"transaction_index,string"`
	Transaction cashTx
	At          string `json:"validated_at"`
}
type cashBlock struct {
	Height       uint64 `json:"height,string"`
	Timestamp    int64  `json:"timestamp,string"`
	Hash         string
	Parent       string `json:"previous_block_hash"`
	Size         uint64 `json:"size_bytes,string"`
	Count        int    `json:"transaction_count,string"`
	Transactions []cashRow
}
type cashNode struct {
	Count   int       `json:"unconfirmed_transaction_count,string"`
	Pending []cashRow `json:"unconfirmed_transactions"`
}
type cashData struct {
	Latest    []cashBlock
	Block     []cashBlock
	Node      []cashNode
	Confirmed []struct {
		Index       int `json:"transaction_index,string"`
		Block       cashBlock
		Transaction cashTx
	} `json:"block_transaction"`
}

func cashQuery(q string) (cashData, error) {
	url := os.Getenv("TXSTREET_BCH_GRAPH")
	if url == "" {
		url = "https://gql.chaingraph.pat.mn/v1/graphql"
	}
	body, _ := json.Marshal(map[string]string{"query": "{" + q + "}"})
	var result struct {
		Data   cashData
		Errors []json.RawMessage
	}
	if err := read(url, body, &result); err != nil {
		return cashData{}, err
	}
	if len(result.Errors) != 0 {
		return cashData{}, badBCH
	}
	return result.Data, nil
}
func cashHash(s string) string { return strings.TrimPrefix(s, `\x`) }
func (r cashRow) tx() (Tx, error) {
	t := r.Transaction
	id := cashHash(t.Hash)
	if _, e := strconv.ParseUint(t.Value, 10, 64); e != nil || !validHash(id) || t.Size <= 0 || t.Size > bchReference {
		return Tx{}, badBCH
	}
	a := cashActivity(t)
	x := Tx{ID: id, Size: min(5, 1+t.Size/150), VSize: float64(t.Size), Amount: t.Value, Paid: strconv.FormatUint(t.Fee, 10), Fee: float64(t.Fee) / float64(t.Size), Activity: a}
	if at, e := time.Parse("2006-01-02T15:04:05", r.At); e == nil {
		x.Seen = at.Unix()
	}
	return x, nil
}
func cashPool() (*Snapshot, error) {
	data, e := cashQuery(`node(where:{name:{_eq:"graph-mainnet"}}){unconfirmed_transaction_count unconfirmed_transactions(limit:10000){validated_at transaction{` + bchFields + `}}}`)
	if e != nil || len(data.Node) != 1 {
		return nil, badBCH
	}
	return data.Node[0].snapshot()
}
func (n cashNode) snapshot() (*Snapshot, error) {
	if n.Pending == nil || len(n.Pending) != n.Count {
		return nil, badBCH
	}
	s := &Snapshot{Total: n.Count, Detailed: &n.Count}
	seen := map[string]bool{}
	pending := make(map[string]bool, len(n.Pending))
	for _, r := range n.Pending {
		pending[cashHash(r.Transaction.Hash)] = true
	}
	for _, r := range n.Pending {
		x, e := r.tx()
		if e != nil || seen[x.ID] || r.Transaction.Coinbase {
			return nil, badBCH
		}
		parents := map[string]bool{}
		for _, in := range r.Transaction.Inputs {
			id := cashHash(in.Hash)
			if pending[id] && !parents[id] {
				x.Parents = append(x.Parents, id)
				parents[id] = true
			}
		}
		s.Pending = append(s.Pending, x)
		s.IDs = append(s.IDs, x.ID)
		seen[x.ID] = true
	}
	return s, nil
}

const cashHeader = "height hash previous_block_hash timestamp size_bytes transaction_count"

func cashLatest(prev *Block) (*Block, error) {
	query := "block(where:{" + bchMain + "},order_by:{height:desc},limit:12){" + cashHeader + "}"
	// On a cold start fetch the header window and first map in one request.
	// Regular polls only need headers until the tip changes.
	if prev == nil {
		query += " latest:block(where:{" + bchMain + "},order_by:{height:desc},limit:1){" + cashHeader + cashRows + "}"
	}
	data, e := cashQuery(query)
	if e != nil || len(data.Block) == 0 {
		return nil, badBCH
	}
	id := cashHash(data.Block[0].Hash)
	if prev != nil && prev.ID == id {
		return prev, nil
	}
	var b *Block
	if len(data.Latest) == 1 && cashHash(data.Latest[0].Hash) == id {
		b, e = cashBlockFor(data.Latest[0], id)
	} else {
		b, e = cashByKey(id)
	}
	if e != nil {
		return nil, e
	}
	headers := []utxoHeader{}
	for _, h := range data.Block {
		headers = append(headers, utxoHeader{ID: cashHash(h.Hash), PreviousBlockHash: cashHash(h.Parent), Height: h.Height, Timestamp: h.Timestamp, Count: h.Count})
	}
	b.ConfirmedTPS = headerTPS(headers)
	return b, nil
}

const cashRows = " transactions(order_by:{transaction_index:asc}){transaction_index transaction{" + bchFields + "}}"

func cashByKey(id string) (*Block, error) {
	var filter string
	if validHash(id) {
		filter = fmt.Sprintf(`hash:{_eq:"\\x%s"}`, id)
	} else if h, e := strconv.ParseUint(id, 10, 32); e == nil {
		filter = fmt.Sprintf("height:{_eq:%d}", h)
	} else {
		return nil, badBCH
	}
	data, e := cashQuery("block(where:{" + bchMain + "," + filter + "},limit:1){" + cashHeader + cashRows + "}")
	if e != nil || len(data.Block) != 1 {
		return nil, badBCH
	}
	return cashBlockFor(data.Block[0], id)
}
func cashBlockFor(h cashBlock, id string) (*Block, error) {
	b := &Block{ID: cashHash(h.Hash), Parent: cashHash(h.Parent), Height: h.Height, Timestamp: h.Timestamp, Used: h.Size, Bytes: h.Size, Limit: bchReference}
	if !validHash(b.ID) || !validHash(b.Parent) || b.Timestamp <= 0 || b.Used == 0 || h.Count < 1 || len(h.Transactions) != h.Count || (id != b.ID && id != strconv.FormatUint(b.Height, 10)) {
		return nil, badBCH
	}
	seen := map[string]bool{}
	for i, r := range h.Transactions {
		x, e := r.tx()
		if e != nil || r.Index != i || seen[x.ID] || r.Transaction.Coinbase != (i == 0) {
			return nil, badBCH
		}
		seen[x.ID] = true
		b.Rows = append(b.Rows, x)
	}
	return b, nil
}

func cashLookup(id string) (map[string]any, error) {
	if !validHash(id) {
		return nil, badBCH
	}
	filter := fmt.Sprintf(`transaction:{hash:{_eq:"\\x%s"}}`, id)
	data, e := cashQuery(`block_transaction(limit:1,where:{block:{` + bchMain + `},` + filter + `}){transaction_index block{` + cashHeader + `} transaction{` + cashDetail + `}} node(where:{name:{_eq:"graph-mainnet"}}){unconfirmed_transactions(where:{` + filter + `}){validated_at transaction{` + cashDetail + `}}}`)
	if e != nil {
		return nil, e
	}
	var row cashRow
	out := map[string]any{}
	if len(data.Confirmed) == 1 {
		b := data.Confirmed[0].Block
		row.Transaction = data.Confirmed[0].Transaction
		out["position"] = data.Confirmed[0].Index + 1
		out["height"] = b.Height
		out["blockHash"] = cashHash(b.Hash)
		out["timestamp"] = b.Timestamp
	} else if len(data.Node) == 1 && len(data.Node[0].Pending) == 1 {
		row = data.Node[0].Pending[0]
	} else {
		return nil, badBCH
	}
	tx, e := row.tx()
	if e != nil || tx.ID != id {
		return nil, badBCH
	}
	if err := cashDetails(row.Transaction, out); err != nil {
		return nil, err
	}
	out["tx"] = tx
	return out, nil
}
func registerCash(mux *http.ServeMux) {
	pool := cachedSnapshot("chaingraph", 10*time.Second, cashPool)
	mux.Handle("GET /pool/bch", serveSnapshot(pool))
	mux.HandleFunc("GET /stats/bch", func(w http.ResponseWriter, r *http.Request) {
		s := pool()
		if s == nil {
			http.Error(w, "Pool unavailable", 503)
			return
		}
		var size uint64
		for _, x := range s.Pending {
			size += uint64(x.VSize)
		}
		lookupJSON(w, Network{At: s.At, Pending: uint64(s.Total), VSize: &size})
	})
	mux.HandleFunc("GET /bch/tx/{id}", func(w http.ResponseWriter, r *http.Request) {
		tx, e := cashLookup(r.PathValue("id"))
		if e != nil {
			http.Error(w, "Transaction unavailable", 502)
			return
		}
		lookupJSON(w, tx)
	})
}

// Published at https://paryonusd.com/ . Includes protocol NFTs as well as PUSD.
const paryonCategory = "2469acc5afa4b10cb5b5c04afb89c3a3ffd61c5da9c01e26d00951cae2a02544"

// Attribute one doorway per transaction. A marker does not prove wallet identity.
func cashActivity(t cashTx) string {
	if t.Coinbase {
		return "coinbase"
	}
	// A Kepler order can also spend Guanaco pools. Preserve the first
	// protocol as the fallback, regardless of where the game input sits.
	first := ""
	guanaco := false
	for _, in := range t.Inputs {
		app := cashProtocol(in)
		if app == "kepler" {
			return app
		}
		guanaco = guanaco || app == "guanaco"
		if first == "" {
			first = app
		}
	}
	if keplerPayment(t, guanaco) {
		return "kepler"
	}
	if first != "" {
		return first
	}
	kind := "payments"
	// Project assets outrank shared price oracles. Priority must not
	// depend on map iteration order or an upstream output sort.
	var tokens, paryon, moria, delphi bool
	record := func(category string) {
		if category == "" {
			return
		}
		tokens = true
		switch cashAssets[cashHash(category)].Door {
		case "paryon":
			paryon = true
		case "moria":
			moria = true
		case "delphi":
			delphi = true
		}
	}
	for _, in := range t.Inputs {
		if in.Previous != nil {
			record(in.Previous.Category)
		}
	}
	for _, o := range t.Outputs {
		record(o.Category)
	}
	switch {
	case paryon:
		return "paryon"
	case moria:
		return "moria"
	case delphi:
		return "delphi"
	case tokens:
		return "cashtokens"
	}
	for _, o := range t.Outputs {
		script := cashHash(o.Script)
		if !strings.HasPrefix(script, "6a") {
			continue
		}
		kind = "op-return"
		switch {
		case strings.HasPrefix(script, "6a0446555a00") && len(script) > 12:
			return "cashfusion"
		case strings.HasPrefix(script, "6a04534c5000") && len(script) > 12:
			return "slp"
		case strings.HasPrefix(script, "6a026d") && len(script) > 8:
			switch script[6:8] {
			case "01", "02", "03", "04", "05", "06", "07", "0a", "0b", "0c", "0d", "0e", "10", "13", "14":
				return "memo"
			}
		}
	}
	return kind
}
