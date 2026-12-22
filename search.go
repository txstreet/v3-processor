package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"regexp"
	"strconv"
	"strings"
)

// Explicit lookups never enter the head, pending or discovery caches.
func registerSearch(mux *http.ServeMux) {
	mux.HandleFunc("GET /{chain}/utxos/{id}", func(w http.ResponseWriter, r *http.Request) {
		chain, id := r.PathValue("chain"), r.PathValue("id")
		if (chain != "btc" && chain != "ltc") || !addressFormats[chain].MatchString(id) {
			http.Error(w, "Invalid address", 400)
			return
		}
		var rows []struct {
			ID     string  `json:"txid"`
			Index  *uint64 `json:"vout"`
			Value  *uint64 `json:"value"`
			Status struct {
				Confirmed *bool   `json:"confirmed"`
				Height    *uint64 `json:"block_height,omitempty"`
			} `json:"status"`
		}
		if read(explorerBase(chain)+"/address/"+id+"/utxo", nil, &rows) != nil || rows == nil {
			http.Error(w, "UTXOs unavailable", 502)
			return
		}
		for _, v := range rows {
			if !validHash(v.ID) || v.Index == nil || v.Value == nil || v.Status.Confirmed == nil || *v.Value > 9007199254740991 {
				http.Error(w, "Invalid output", 502)
				return
			}
		}
		lookupJSON(w, rows)
	})
	for _, chain := range []string{"eth", "btc", "ltc", "bch"} {
		mux.HandleFunc("GET /blocks/"+chain+"/{id}", func(w http.ResponseWriter, r *http.Request) {
			id := strings.ToLower(r.PathValue("id"))
			height, err := strconv.ParseUint(id, 10, 32)
			hash := isChainHash(chain, id)
			if !hash && (err != nil || strconv.FormatUint(height, 10) != id) {
				http.Error(w, "Invalid height or block ID", 400)
				return
			}
			var block *Block
			if chain == "eth" {
				key := id
				if !hash {
					key = "0x" + strconv.FormatUint(height, 16)
				}
				block, err = ethereumBlock(key, hash)
			} else if chain == "bch" {
				block, err = cashByKey(id)
			} else {
				block, err = utxoByKey(explorerBase(chain), id, hash, height)
			}
			if err != nil || block == nil || !isChainHash(chain, block.ID) || block.Limit == 0 ||
				(hash && block.ID != id) || (!hash && block.Height != height) {
				http.Error(w, "Block unavailable", 502)
				return
			}
			lookupJSON(w, block)
		})
		mux.HandleFunc("GET /address/"+chain+"/{id}", func(w http.ResponseWriter, r *http.Request) {
			id := r.PathValue("id")
			if chain == "bch" || !addressFormats[chain].MatchString(id) {
				http.Error(w, "Invalid address format", 400)
				return
			}
			summary, err := addressSummary(chain, id)
			if err != nil {
				http.Error(w, "Address unavailable", 502)
				return
			}
			if chain == "eth" && r.URL.Query().Get("code") == "1" {
				var code string
				if rpc("eth_getCode", []any{id, "latest"}, &code) == nil && strings.HasPrefix(code, "0x") {
					if b, err := hex.DecodeString(code[2:]); err == nil {
						n := len(b)
						summary.CodeBytes = &n
						if n == 23 && strings.HasPrefix(code, "0xef0100") {
							summary.Delegate = "0x" + code[8:]
						}
					}
				}
			}
			lookupJSON(w, summary)
		})
		mux.HandleFunc("GET /search/"+chain+"/{id}", func(w http.ResponseWriter, r *http.Request) {
			id := strings.ToLower(r.PathValue("id"))
			if !isChainHash(chain, id) {
				http.Error(w, "Invalid hash", 400)
				return
			}
			kind := identifyHash(chain, id, r.URL.Query().Get("source"))
			lookupJSON(w, map[string]string{"chain": chain, "id": id, "kind": kind})
		})
	}
}

func lookupJSON(w http.ResponseWriter, data any) {
	w.Header().Set("Cache-Control", "private, max-age=10")
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}
func isChainHash(chain, id string) bool {
	if chain == "eth" {
		return strings.HasPrefix(id, "0x") && validHash(id[2:])
	}
	return validHash(id)
}

func utxoByKey(base, id string, hash bool, height uint64) (*Block, error) {
	var header utxoHeader
	if hash {
		if err := read(base+"/block/"+id, nil, &header); err != nil || header.ID != id {
			return nil, errors.New("block ID mismatch")
		}
	} else {
		var headers []utxoHeader
		if err := read(base+"/v1/blocks/"+id, nil, &headers); err != nil || len(headers) == 0 || headers[0].Height != height {
			return nil, errors.New("height unavailable")
		}
		header = headers[0]
	}
	if !validHash(header.ID) || header.Weight == 0 {
		return nil, errors.New("invalid header")
	}
	return utxoSummary(base, header)
}

// A hash alone does not specify the network or object type. Only accept
// responses that include the exact requested ID. Unavailable is inconclusive.
func identifyHash(chain, id, source string) string {
	if chain == "bch" {
		if _, e := cashLookup(id); e == nil {
			return "tx"
		}
		if strings.HasPrefix(id, "000000") {
			if _, e := cashByKey(id); e == nil {
				return "block"
			}
		}
		return ""
	}
	if chain == "eth" {
		var obj struct{ Hash string }
		if source == "tatum" && rpcAt(tatumRPC, "eth_getTransactionByHash", []any{id}, &obj) == nil && obj.Hash == id {
			return "tx"
		}
		if rpc("eth_getTransactionByHash", []any{id}, &obj) == nil && obj.Hash == id {
			return "tx"
		}
		if rpc("eth_getBlockByHash", []any{id, false}, &obj) == nil && obj.Hash == id {
			return "block"
		}
	} else {
		base := explorerBase(chain)
		var tx struct{ Txid string }
		var b struct{ ID string }
		// Try block first for common BTC block hash prefixes, but always
		// validate the response and try both types on either network.
		blockFirst := strings.HasPrefix(id, "000000")
		if blockFirst && read(base+"/block/"+id, nil, &b) == nil && b.ID == id {
			return "block"
		}
		if read(base+"/tx/"+id, nil, &tx) == nil && tx.Txid == id {
			return "tx"
		}
		if !blockFirst && read(base+"/block/"+id, nil, &b) == nil && b.ID == id {
			return "block"
		}
	}
	return "unknown"
}

var addressFormats = map[string]*regexp.Regexp{
	"eth": addressPattern,
	"btc": regexp.MustCompile("^(bc1[ac-hj-np-z02-9]{11,87}|[13][1-9A-HJ-NP-Za-km-z]{25,34})$"),
	"ltc": regexp.MustCompile("^(ltc1[ac-hj-np-z02-9]{11,86}|[LM3][1-9A-HJ-NP-Za-km-z]{25,34})$"),
}

type addressTx struct {
	Selector  string `json:"selector,omitempty"`
	Paid      string `json:"paid,omitempty"`
	Timestamp int64  `json:"timestamp,omitempty"`
	BlockHash string `json:"blockHash,omitempty"`
	From      string `json:"from,omitempty"`
	To        string `json:"to,omitempty"`
	Amount    string `json:"amount,omitempty"`
	Execution string `json:"execution,omitempty"`
	Delta     string `json:"delta,omitempty"`

	ID     string  `json:"id"`
	Height *uint64 `json:"height,omitempty"`
}

// Reuse the observed transaction and containing block. Pending rows have
// no inclusion time or paid fee, even if a cached quote is available.
func addressActivity(tx Tx, block *Block) addressTx {
	row := addressTx{ID: tx.ID, From: tx.From, To: tx.To, Amount: tx.Amount, Selector: tx.Selector}
	if block != nil {
		row.Height = &block.Height
		row.BlockHash = block.ID
		row.Timestamp = block.Timestamp
		row.Execution = tx.Execution
		row.Paid = tx.Paid
	}
	return row
}

type addressInfo struct {
	Address string `json:"address"`

	Received  string       `json:"received,omitempty"`
	Sent      string       `json:"spent,omitempty"`
	Unspent   *uint64      `json:"unspent,omitempty"`
	Delta     string       `json:"pendingDelta,omitempty"`
	CodeBytes *int         `json:"codeBytes,omitempty"`
	Delegate  string       `json:"delegate,omitempty"`
	Balance   string       `json:"balance"`
	Nonce     *uint64      `json:"nonce,omitempty"`
	Confirmed *uint64      `json:"confirmed,omitempty"`
	Pending   *uint64      `json:"pending,omitempty"`
	Recent    *[]addressTx `json:"recent,omitempty"`
}

type outpoint struct {
	Address string `json:"scriptpubkey_address"`
	Value   *uint64
}

func addressSummary(chain, id string) (addressInfo, error) {
	result := addressInfo{Address: id}
	if chain == "eth" {
		var balance, nonce string
		args := []any{id, "latest"}
		if err := rpc("eth_getBalance", args, &balance); err != nil {
			return result, err
		}
		v, ok := new(big.Int).SetString(balance, 0)
		if !ok || !strings.HasPrefix(balance, "0x") || v.Sign() < 0 {
			return result, errors.New("invalid balance")
		}
		result.Balance = v.String()
		if rpc("eth_getTransactionCount", args, &nonce) == nil && strings.HasPrefix(nonce, "0x") {
			if count, err := strconv.ParseUint(nonce[2:], 16, 64); err == nil {
				result.Nonce = &count
			}
		}
		return result, nil
	}
	type stats struct {
		Funded  *uint64 `json:"funded_txo_sum"`
		Spent   *uint64 `json:"spent_txo_sum"`
		Outputs *uint64 `json:"funded_txo_count"`
		Inputs  *uint64 `json:"spent_txo_count"`
		Count   *uint64 `json:"tx_count"`
	}
	var data struct {
		Address string
		Chain   stats `json:"chain_stats"`
		Pool    stats `json:"mempool_stats"`
	}
	url := explorerBase(chain) + "/address/" + id
	if err := read(url, nil, &data); err != nil {
		return result, err
	}
	c := data.Chain
	if data.Address != id || c.Spent == nil || c.Funded == nil || *c.Funded < *c.Spent || c.Count == nil {
		return result, errors.New("invalid address summary")
	}
	result.Balance = strconv.FormatUint(*c.Funded-*c.Spent, 10)
	result.Received = strconv.FormatUint(*c.Funded, 10)
	result.Sent = strconv.FormatUint(*c.Spent, 10)
	if c.Outputs != nil && c.Inputs != nil && *c.Outputs >= *c.Inputs {
		n := *c.Outputs - *c.Inputs
		result.Unspent = &n
	}
	if data.Pool.Funded != nil && data.Pool.Spent != nil {
		result.Delta = new(big.Int).Sub(new(big.Int).SetUint64(*data.Pool.Funded), new(big.Int).SetUint64(*data.Pool.Spent)).String()
	}
	result.Confirmed = c.Count
	result.Pending = data.Pool.Count
	var rows []struct {
		Txid string
		Fee  *uint64
		Vin  []struct {
			Prevout  *outpoint
			Coinbase bool `json:"is_coinbase"`
		}
		Vout   []outpoint
		Status struct {
			Confirmed *bool
			Height    *uint64 `json:"block_height"`
			BlockHash string  `json:"block_hash"`
			Time      int64   `json:"block_time"`
		}
	}
	if read(url+"/txs", nil, &rows) == nil && rows != nil {
		recent := []addressTx{}
		for _, r := range rows {
			if !validHash(r.Txid) || r.Status.Confirmed == nil {
				continue
			}
			item := addressTx{ID: r.Txid}
			if r.Fee != nil {
				item.Paid = strconv.FormatUint(*r.Fee, 10)
			}
			known := len(r.Vin) > 0 && len(r.Vout) > 0
			delta := new(big.Int)
			for _, in := range r.Vin {
				if in.Coinbase {
					continue
				}
				if in.Prevout == nil || in.Prevout.Value == nil {
					known = false
					break
				}
				if in.Prevout.Address == id {
					delta.Sub(delta, new(big.Int).SetUint64(*in.Prevout.Value))
				}
			}
			for _, out := range r.Vout {
				if out.Value == nil {
					known = false
					break
				}
				if out.Address == id {
					delta.Add(delta, new(big.Int).SetUint64(*out.Value))
				}
			}
			if known {
				item.Delta = delta.String()
			}
			if *r.Status.Confirmed {
				if r.Status.Height == nil {
					continue
				}
				item.Height = r.Status.Height
				if validHash(r.Status.BlockHash) {
					item.BlockHash = r.Status.BlockHash
				}
				item.Timestamp = r.Status.Time
			}
			recent = append(recent, item)
			if len(recent) >= 25 {
				break
			}
		}
		result.Recent = &recent
	}
	return result, nil
}
