package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const btcBase = "https://mempool.space/api"

const ltcBase = "https://litecoinspace.org/api"

func explorerBase(chain string) string {
	if chain == "ltc" {
		return ltcBase
	}
	return btcBase
}

var client = &http.Client{Timeout: 12 * time.Second}

func read(url string, payload []byte, result any) error {
	var res *http.Response
	var err error
	if payload == nil {
		req, buildErr := http.NewRequest(http.MethodGet, url, nil)
		if buildErr != nil {
			return buildErr
		}
		req.Header.Set("User-Agent", "TxStreet/3.0 (+https://txstreet.com)")
		res, err = client.Do(req)
	} else {
		if ethHTTPClient != nil && (url == publicRPC || url == fallbackRPC) {
			return ethHTTPClient.post(url, payload, result)
		}
		res, err = client.Post(url, "application/json", bytes.NewReader(payload))
	}
	return decodeResponse(res, err, result)
}
func decodeResponse(res *http.Response, err error, result any) error {
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fmt.Errorf("upstream HTTP %d", res.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(res.Body, 32<<20)).Decode(result)
}

const publicRPC = "https://ethereum-rpc.publicnode.com"
const tatumRPC = "https://ethereum-mainnet.gateway.tatum.io"

func rpc(method string, args []any, out any) error {
	return rpcAt(publicRPC, method, args, out)
}
func rpcAt(endpoint, method string, args []any, out any) error {
	input, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": args})
	var msg struct{ Result json.RawMessage }
	if err := read(endpoint, input, &msg); err != nil {
		return err
	}
	if len(msg.Result) == 0 || string(msg.Result) == "null" {
		return errors.New("missing RPC result")
	}
	return json.Unmarshal(msg.Result, out)
}

type Tx struct {
	Parents        []string `json:"parents,omitempty"`
	Rounded        bool     `json:"rounded,omitempty"`
	Transfers      int      `json:"transfers,omitempty"`
	Operations     int      `json:"operations,omitempty"`
	Blobs          int      `json:"blobs,omitempty"`
	Authorizations int      `json:"authorizations,omitempty"`

	hint         string
	Activity     string   `json:"activity,omitempty"`
	Selector     string   `json:"selector,omitempty"`
	Cap          *float64 `json:"cap,omitempty"`
	Priority     *float64 `json:"priority,omitempty"`
	ID           string   `json:"id"`
	Fee          float64  `json:"fee"`
	Size         int      `json:"size"`
	Amount       string   `json:"amount"`
	Paid         string   `json:"paid,omitempty"`
	From         string   `json:"from,omitempty"`
	To           string   `json:"to,omitempty"`
	AccountNonce *uint64  `json:"accountNonce,omitempty"`
	Nonce        uint64   `json:"nonce,omitempty"`
	Gas          uint64   `json:"gas,omitempty"`
	Used         uint64   `json:"used,omitempty"`
	Execution    string   `json:"execution,omitempty"`
	VSize        float64  `json:"vsize,omitempty"`
	Seen         int64    `json:"seen,omitempty"`
}
type Block struct {
	ConfirmedTPS  float64 `json:"confirmedTPS,omitempty"`
	ReceiptSource string  `json:"receiptSource,omitempty"`
	Bytes         uint64  `json:"bytes,omitempty"`
	Difficulty    float64 `json:"difficulty,omitempty"`
	events        []observation
	ID            string  `json:"id"`
	Parent        string  `json:"parent"`
	Height        uint64  `json:"height"`
	Timestamp     int64   `json:"timestamp"`
	Used          uint64  `json:"used"`
	Limit         uint64  `json:"limit"`
	BaseFee       float64 `json:"baseFee,omitempty"`
	Producer      string  `json:"producer"`
	Rows          []Tx    `json:"rows"`
}

// Return only the fields needed for gas forecasting. The recent window
// starts with the head, which already travels in full on the first poll.
type gasSample struct {
	To       string `json:"to,omitempty"`
	Selector string `json:"selector,omitempty"`
	Gas      uint64 `json:"gas"`
	Used     uint64 `json:"used"`
}

type gasHistoryBlock struct {
	ID     string      `json:"id"`
	Parent string      `json:"parent"`
	Height uint64      `json:"height"`
	Rows   []gasSample `json:"rows"`
}

func gasHistory(window []*Block) []gasHistoryBlock {
	var out []gasHistoryBlock
	for i := 1; i < len(window) && i < 12; i++ {
		b := window[i]
		if window[i-1].Parent != b.ID || b.Height+1 != window[i-1].Height {
			break
		}
		item := gasHistoryBlock{ID: b.ID, Parent: b.Parent, Height: b.Height, Rows: make([]gasSample, 0, len(b.Rows))}
		for _, t := range b.Rows {
			if t.Used >= 21000 && t.Used <= t.Gas {
				item.Rows = append(item.Rows, gasSample{t.To, t.Selector, t.Gas, t.Used})
			}
		}
		out = append(out, item)
	}
	return out
}

func num(s string) uint64                      { v, _ := strconv.ParseUint(s, 0, 64); return v }
func ethereum(previous *Block) (*Block, error) { return liveEthereum(previous, nil) }
func liveEthereum(previous *Block, cache *receiptCache) (*Block, error) {
	head, err := liveRead(publicRPC, func(endpoint string) (string, error) {
		var head string
		if err := rpcAt(endpoint, "eth_blockNumber", []any{}, &head); err != nil {
			return "", err
		}
		if num(head) == 0 || previous != nil && num(head) < previous.Height {
			return "", errors.New("lagging Ethereum provider")
		}
		return head, nil
	})
	if err != nil {
		return nil, err
	}
	if previous != nil && previous.Height == num(head) && time.Since(time.Unix(previous.Timestamp, 0)) < 30*time.Second {
		return previous, nil
	}
	return readEVMBlock(publicRPC, head, false, false, cache)
}

func ethereumBlock(key string, byHash bool) (*Block, error) {
	return readBlockAt(publicRPC, key, byHash, false, nil)
}

func evmBlock(endpoint, key string, byHash, checkpoint bool) (*Block, error) {
	return readEVMBlock(endpoint, key, byHash, checkpoint, nil)
}
func readEVMBlock(endpoint, key string, byHash, checkpoint bool, cache *receiptCache) (*Block, error) {
	return liveRead(endpoint, func(provider string) (*Block, error) { return readBlockAt(provider, key, byHash, checkpoint, cache) })
}
func readBlockAt(endpoint, key string, byHash, checkpoint bool, cache *receiptCache) (*Block, error) {
	method := "eth_getBlockByNumber"
	if byHash {
		method = "eth_getBlockByHash"
	}
	var b struct {
		Hash, ParentHash, Number, Timestamp, GasUsed, GasLimit, BaseFeePerGas, Miner, Size string
		Transactions                                                                       []struct {
			Hash, GasPrice, Value, From, To, Gas, Nonce, Input string
			BlobVersionedHashes                                []string
			AuthorizationList                                  []authorization
		}
	}
	if err := rpcAt(endpoint, method, []any{key, true}, &b); err != nil {
		return nil, err
	}
	if b.Transactions == nil || b.Hash == "" || b.Number == "" || num(b.GasLimit) == 0 || (byHash && key != b.Hash) || (!checkpoint && !byHash && key != b.Number) {
		return nil, errors.New("invalid ETH block")
	}
	var receipts []blockReceipt
	source := ""
	if !checkpoint && len(b.Transactions) > 0 {
		if cache != nil {
			ids := make([]string, len(b.Transactions))
			for i, t := range b.Transactions {
				ids[i] = t.Hash
			}
			receipts = cache.match(b.Hash, num(b.Number), num(b.GasUsed), ids)
			for i, r := range receipts {
				if num(r.GasUsed) > num(b.Transactions[i].Gas) || b.Transactions[i].GasPrice == "" {
					receipts = nil
					break
				}
			}
		}
		if receipts != nil {
			source = "puddle"
		} else {
			var err error
			source, err = liveRead(endpoint, func(provider string) (string, error) {
				receipts = nil
				if err := rpcAt(provider, "eth_getBlockReceipts", []any{b.Hash}, &receipts); err != nil {
					return "", err
				}
				if provider == fallbackRPC {
					return "flashbots", nil
				}
				return "publicnode", nil
			})
			if err != nil || len(receipts) != len(b.Transactions) {
				receipts = nil
				source = "unavailable"
			}
			for i, r := range receipts {
				if r.BlockHash != b.Hash || r.TransactionHash != b.Transactions[i].Hash || num(r.GasUsed) == 0 || (r.Status != "0x0" && r.Status != "0x1") {
					source = "unavailable"
					receipts = nil
					break
				}
			}
		}
	}
	out := &Block{ReceiptSource: source, Bytes: num(b.Size), ID: b.Hash, Parent: b.ParentHash, Height: num(b.Number), Timestamp: int64(num(b.Timestamp)), Used: num(b.GasUsed), Limit: num(b.GasLimit), Producer: b.Miner, BaseFee: float64(num(b.BaseFeePerGas)) / 1e9, Rows: []Tx{}}
	for i, t := range b.Transactions {
		value, ok := new(big.Int).SetString(t.Value, 0)
		if !ok || t.Hash == "" {
			return nil, errors.New("missing transaction")
		}
		price := num(t.GasPrice)
		nonce, err := quantityNonce(t.Nonce)
		if err != nil || t.From == "" {
			return nil, errors.New("invalid Ethereum block sender or nonce")
		}
		tx := Tx{Blobs: len(t.BlobVersionedHashes), Authorizations: len(t.AuthorizationList), ID: t.Hash, Selector: callSelector(t.Input), Amount: value.String(), From: strings.ToLower(t.From), To: strings.ToLower(t.To), Gas: num(t.Gas), Nonce: nonce}
		if i < len(receipts) {
			r := receipts[i]
			if r.BlockHash == b.Hash && r.TransactionHash == t.Hash {
				tx.Used = num(r.GasUsed)
				for _, log := range r.Logs {
					if start := eventStart(log); start > 0 {
						out.events = append(out.events, observation{t.Hash, out.Height, log})
						switch {
						case log.Topics[0] == operationTopic && len(log.Data) == 258:
							tx.Operations++
						case log.Topics[0] == transferTopic && ((len(log.Topics) == 4 && log.Data == "0x") || (len(log.Topics) == 3 && len(log.Data) == 66)):
							tx.Transfers++
						case start == 2 && log.Topics[0] != operationTopic:
							tx.Transfers++
						}
					}
					if tx.hint == "ERC-721" || !strings.EqualFold(log.Address, tx.To) {
						continue
					}
					tx.hint = "contract"
					if len(log.Topics) == 4 && log.Topics[0] == "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef" && log.Data == "0x" {
						tx.hint = "ERC-721"
					}
				}
				if r.EffectiveGasPrice != "" {
					price = num(r.EffectiveGasPrice)
				}
				tx.Paid = new(big.Int).Mul(new(big.Int).SetUint64(price), new(big.Int).SetUint64(tx.Used)).String()
				if r.Status == "0x1" {
					tx.Execution = "Success"
				} else if r.Status == "0x0" {
					tx.Execution = "Reverted"
				}
			}
		}
		tx.Fee = float64(price) / 1e9
		gas := tx.Used
		if gas == 0 {
			gas = tx.Gas
		}
		tx.Size = min(5, 1+int(gas/40000))
		out.Rows = append(out.Rows, tx)
	}
	return out, nil
}
func bitcoin(previous *Block) (*Block, error) {
	return utxoBlock(previous, btcBase)
}
func litecoin(previous *Block) (*Block, error) {
	return utxoBlock(previous, ltcBase)
}

type utxoHeader struct {
	ID, PreviousBlockHash string
	Height, Weight, Size  uint64
	Difficulty            float64
	Timestamp             int64
	Count                 int `json:"tx_count"`
	Extras                struct{ Pool struct{ Name string } }
}

// Headers are newest first. Only count transactions for which a linked
// parent provides the start of the interval. Individual mining timestamps
// can be out of order, so use elapsed time across the entire linked span.
func headerTPS(headers []utxoHeader) float64 {
	if len(headers) < 2 || headers[0].Timestamp <= 0 {
		return 0
	}
	var count int64
	end := headers[0].Timestamp
	for i := 1; i < len(headers) && i < 12; i++ {
		child, parent := headers[i-1], headers[i]
		if child.Count <= 0 || parent.Timestamp <= 0 || child.Height == 0 || child.Height-1 != parent.Height || len(parent.ID) != 64 || child.PreviousBlockHash != parent.ID {
			break
		}
		count += int64(child.Count)
		end = parent.Timestamp
	}
	if end >= headers[0].Timestamp {
		return 0
	}
	return float64(count) / float64(headers[0].Timestamp-end)
}

func utxoBlock(previous *Block, base string) (*Block, error) {
	var blocks []utxoHeader
	if err := read(base+"/v1/blocks", nil, &blocks); err != nil {
		return nil, err
	}
	if len(blocks) == 0 || len(blocks[0].ID) != 64 {
		return nil, errors.New("missing UTXO head")
	}
	b := blocks[0]
	if previous != nil && previous.ID == b.ID {
		return previous, nil
	}
	out, err := utxoSummary(base, b)
	if err == nil {
		out.ConfirmedTPS = headerTPS(blocks)
	}
	return out, err
}
func utxoSummary(base string, b utxoHeader) (*Block, error) {
	var rows []struct {
		Txid  string
		Flags uint64
		Fee   sats
		Value uint64
		Vsize float64
		Time  int64
	}
	if err := read(base+"/v1/block/"+b.ID+"/summary", nil, &rows); err != nil {
		return nil, err
	}
	if len(rows) != b.Count || b.Count == 0 {
		return nil, errors.New("incomplete UTXO block")
	}
	out := &Block{Bytes: b.Size, Difficulty: b.Difficulty, ID: b.ID, Parent: b.PreviousBlockHash, Height: b.Height, Timestamp: b.Timestamp, Used: b.Weight, Limit: 4000000, Producer: b.Extras.Pool.Name}
	for _, r := range rows {
		if r.Vsize <= 0 || r.Txid == "" {
			return nil, errors.New("invalid UTXO summary")
		}
		activity := ""
		if base == btcBase {
			activity = bitcoinActivity(r.Flags)
		}
		out.Rows = append(out.Rows, Tx{Activity: activity, ID: r.Txid, Fee: float64(r.Fee) / r.Vsize, Amount: strconv.FormatUint(r.Value, 10), Paid: strconv.FormatUint(uint64(r.Fee), 10), VSize: r.Vsize, Size: min(5, 1+int(r.Vsize/150)), Seen: r.Time})
	}
	return out, nil
}

type headHint struct {
	height uint64
	id     string
}

type cache struct {
	sync.Mutex
	last      time.Time
	b         *Block
	responses *blockResponses
	err       error
}

func registerLive(mux *http.ServeMux, eth *poolHub) map[string]func() (*Block, error) {
	readers := map[string]func() (*Block, error){}
	for chain, fetch := range map[string]func(*Block) (*Block, error){"eth": func(prev *Block) (*Block, error) { return liveEthereum(prev, eth.receipts) }, "btc": bitcoin, "ltc": litecoin, "bch": cashLatest} {
		c := new(cache)
		var recent []*Block
		readHead := func(hint headHint) (*Block, error, []*Block, *blockResponses) {
			c.Lock()
			defer c.Unlock()
			ttl := 2 * time.Second
			if chain != "eth" {
				ttl = 12 * time.Second
			}
			if chain == "bch" && c.b == nil && c.err != nil {
				ttl = 4 * time.Second
			}
			wake := hint.id != "" && c.b != nil && hint.height >= c.b.Height && hint.id != c.b.ID
			if wake || time.Since(c.last) > ttl {
				var next *Block
				var err error
				if wake {
					next, err = readEVMBlock(publicRPC, fmt.Sprintf("0x%x", hint.height), false, false, eth.receipts)
					if err == nil && next.ID == c.b.ID {
						next = c.b
					}
				} else {
					next, err = fetch(c.b)
				}
				c.err = err
				if err == nil {
					if chain == "eth" {
						if next != c.b {
							branch, reset, linkErr := linkedHeads(c.b, next, func(hash string) (*Block, error) { return evmBlock(publicRPC, hash, true, true) })
							if linkErr != nil {
								c.err = linkErr
								c.last = time.Now()
								return c.b, c.err, recent, c.responses
							}
							if reset {
								recent = nil
							}
							eth.accept(branch, reset)
							for _, block := range branch {
								recent = append([]*Block{block}, recent...)
								recent = recent[:min(12, len(recent))]
								eth.projects.observe(block.Rows, 0)
							}
						} else {
							eth.Lock()
							eth.headChecked = time.Now()
							eth.Unlock()
						}
					}
					if next != c.b && next != nil {
						c.responses = newBlockResponses(next, recent)
					}
					c.b = next
				} else {
					fmt.Println(chain, err)
				}
				c.last = time.Now()
			}
			return c.b, c.err, recent, c.responses
		}
		if chain == "eth" {
			eth.wake = make(chan headHint, 1)
			eth.readHead = func(hint headHint) { readHead(hint) }
		}
		readers[chain] = func() (*Block, error) { b, e, _, _ := readHead(headHint{}); return b, e }
		handle := func(w http.ResponseWriter, r *http.Request) {
			b, err, window, responses := readHead(headHint{})
			w.Header().Set("Cache-Control", "no-store")
			if err != nil || b == nil {
				http.Error(w, "Upstream unavailable", 503)
				return
			}
			if strings.HasPrefix(r.URL.Path, "/head/") {
				data := map[string]any{"height": b.Height, "id": b.ID, "timestamp": b.Timestamp}
				if address := r.URL.Query().Get("address"); chain == "eth" && addressPattern.MatchString(address) {
					data["blocks"] = len(window)
					data["events"], data["truncated"] = addressEvents(window, address)
					rows := []addressTx{}
					seen := map[string]bool{}
					for _, block := range window {
						for _, tx := range block.Rows {
							if tx.From == address || tx.To == address {
								rows = append(rows, addressActivity(tx, block))
								seen[tx.ID] = true
							}
						}
					}
					eth.Lock()
					if eth.current != nil && eth.stream && eth.canPublishLocked() {
						data["pool"] = "TxStreet Pool"
						for _, tx := range eth.current.rows {
							if !seen[tx.ID] && (tx.From == address || tx.To == address) {
								rows = append(rows, addressActivity(tx, nil))
							}
						}
					}
					eth.Unlock()
					data["recent"] = rows
				}
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(data)
				return
			}
			responses.serve(w, r)
		}
		mux.HandleFunc("GET /blocks/"+chain, handle)
		mux.HandleFunc("GET /head/"+chain, handle)
	}
	return readers
}

// Some summaries encode integer fees with floating-point noise (510.00000000000006).
type sats uint64

func (v *sats) UnmarshalJSON(data []byte) error {
	n, err := strconv.ParseFloat(string(data), 64)
	if err != nil || n < 0 || n > 2100000000000000 || math.Abs(n-math.Round(n)) > 1e-6 {
		return errors.New("invalid satoshi fee")
	}
	*v = sats(math.Round(n))
	return nil
}

// Return oldest first. Never apply a partial parent walk. For long gaps
// (including a sleeping relay), restart verification from the new head.
func linkedHeads(previous, next *Block, parent func(string) (*Block, error)) ([]*Block, bool, error) {
	branch := []*Block{next}
	if previous == nil {
		return branch, false, nil
	}
	if next.Height <= previous.Height || next.Height-previous.Height > 12 {
		return branch, true, nil
	}
	for block := next; block.Height > previous.Height+1; {
		b, err := parent(block.Parent)
		if err != nil {
			return nil, false, err
		}
		if b.ID != block.Parent || b.Height+1 != block.Height {
			return nil, false, errors.New("unlinked Ethereum block")
		}
		branch = append([]*Block{b}, branch...)
		block = b
	}
	return branch, branch[0].Parent != previous.ID, nil
}
