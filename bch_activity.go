package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"regexp"
	"strings"
)

// CashToken amounts are decimal strings throughout, including on the wire.
// A zero amount can carry a mutable or minting NFT.
type cashOutput struct {
	Spenders []struct {
		Index       int `json:"input_index,string"`
		Transaction struct{ Hash string }
	} `json:"spent_by"`
	Index      int    `json:"output_index,string"`
	Value      string `json:"value_satoshis"`
	Script     string `json:"locking_bytecode"`
	Category   string `json:"token_category"`
	Amount     string `json:"fungible_token_amount"`
	Capability string `json:"nonfungible_token_capability"`
	Commitment string `json:"nonfungible_token_commitment"`
}
type cashInput struct {
	Index    int         `json:"input_index,string"`
	Hash     string      `json:"outpoint_transaction_hash"`
	Vout     uint32      `json:"outpoint_index,string"`
	Sequence uint32      `json:"sequence_number,string"`
	Unlock   string      `json:"unlocking_bytecode"`
	Previous *cashOutput `json:"outpoint"`
}

// Match the *whole* revealed pool program. Owner hashes are constructor data.
// Cauldron Swap SDK contract.js and Guanaco v1 /pools covenant spends.
// These identify protocol use, including withdrawals, not necessarily swaps.
const poolStart = "^746376a914[0-9a-f]{40}88ac67c0d1c0ce88c25288c0cdc0c788c0c6"

var cauldronPool = regexp.MustCompile(poolStart + "c0d095c0c6c0cc9490539502e80396c0cc7c94c0d3957ca268$")
var guanacoPool = regexp.MustCompile(poolStart + "c0cc9490(021027|5595021027|0164|02e803|529502e803|539502e803|559502e803|02c800|02f401|0132|02d007)96765a96c48cc09476cc5279a269cd1976a914[0-9a-f]{40}88ac8894c0c6c0d095c0cc527994c0d395a17768$")

// Consume a single script push, including the small integer opcodes.
func cashPush(b []byte) (data, rest []byte, ok bool) {
	if len(b) == 0 {
		return
	}
	n := int(b[0])
	b = b[1:]
	switch {
	case n <= 75:
	case n == 76 && len(b) >= 1:
		n, b = int(b[0]), b[1:]
	case n == 77 && len(b) >= 2:
		n, b = int(binary.LittleEndian.Uint16(b)), b[2:]
	case n == 78 && len(b) >= 4:
		n, b = int(binary.LittleEndian.Uint32(b)), b[4:]
	case n == 79 || n >= 81 && n <= 96:
		return nil, b, true
	default:
		return
	}
	if n < 0 || n > len(b) {
		return
	}
	return b[:n], b[n:], true
}

func cashProtocol(in cashInput) string {
	if in.Previous == nil {
		return ""
	}
	lock := cashHash(in.Previous.Script)
	if len(lock) != 70 || !strings.HasPrefix(lock, "aa20") || !strings.HasSuffix(lock, "87") {
		return ""
	}
	if keplerFund(lock) {
		return "kepler"
	}
	b, e := hex.DecodeString(cashHash(in.Unlock))
	if e != nil {
		return ""
	}
	var script []byte
	for len(b) > 0 {
		var ok bool
		script, b, ok = cashPush(b)
		if !ok {
			return ""
		}
	}
	if len(script) < 68 {
		return ""
	}
	// Verify the last push is the program committed to by this P2SH32 outpoint.
	hash := sha256.Sum256(script)
	hash = sha256.Sum256(hash[:])
	if hex.EncodeToString(hash[:]) != lock[4:68] {
		return ""
	}
	if keplerProgram(script) {
		return "kepler"
	}
	if len(script) <= 128 && in.Previous.Category != "" {
		program := hex.EncodeToString(script)
		if cauldronPool.MatchString(program) {
			return "cauldron"
		}
		if guanacoPool.MatchString(program) {
			return "guanaco"
		}
	}
	// @generalprotocols/anyhedge-contracts 0.12.1, v0.12/bytecode.hex
	// Constructor arguments vary, the compiled code after them does not.
	if len(script) >= 175 {
		for j := 0; j < 13; j++ {
			_, rest, ok := cashPush(script)
			if !ok {
				return ""
			}
			script = rest
		}
		h := sha256.Sum256(script)
		if hex.EncodeToString(h[:]) == "74418e6a1ca246ea9142f026d6a39a0683f0af0074b29c7fded89d3bdf723de6" {
			return "anyhedge"
		}
	}
	return ""
}

// Registry keyed by exact category. See https://docs.moria.money/technical/deployment/
// and https://paryonusd.com/ (ParyonUSD BCMR). Never trust a ticker alone.
const moriaCategory = "905c7a59452f4d2bad9a5d4938dd1c3e08aa77148b34d42ec5d5b7e419216e70"
const moriaV1 = "b38a33f750f84c5c169a6f23cb873e6e79605021585d4f3408789689ed87f366"
const delphiCategory = "22d2f91c9b52dd81e6bf4b61253e15596feebeff8946c081b295fd8fa31aef18"

type cashAsset struct {
	Door     string `json:"-"`
	Name     string `json:"name"`
	Decimals int    `json:"decimals"`
}

var cashAssets = map[string]cashAsset{
	paryonCategory: {"paryon", "ParyonUSD", 2},
	moriaCategory:  {"moria", "MUSD", 6},
	"a32fbab0c6524dc7bd4195dcd6056c741c0e2ad1f8d7c3a55afa8cf1d70e9cfe": {"moria", "sMUSD", 6},
	"6b2c146d2dd5e28193f909bfa2dce1fa5a25242374913e1704ceabc8577255de": {"moria", "MITHRIL", 6},
	"8dcab83b61975db32327ff146e0e64015bfb9b41cf7764891244e49ec9fc32ce": {"moria", "Moria Loan", 0},
	"a6936fdcc04995a3fe088fa6396fd0720298620b0c32cb2b5a09bab370f63351": {"moria", "Moria Flask", 0},
	"476530725b60282dc679fbcde62492f4ba579cda1a2deccb082948508d015d67": {"moria", "Moria rate oracle", 0},
	delphiCategory: {"delphi", "Delphi oracle", 0},
	moriaV1:        {"moria", "MUSD v1 (retired)", 2},
}
