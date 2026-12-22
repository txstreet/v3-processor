package main

import (
	"encoding/hex"
	"strconv"
	"strings"
)

// Standard mainnet CashAddr encoding of the locking bytecode. Token-aware
// display variants use the same locking bytecode as their regular equivalents.
func cashAddress(version byte, payload string) string {
	data, err := hex.DecodeString(payload)
	if err != nil {
		return ""
	}
	const alphabet = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"
	var out strings.Builder
	out.WriteString("bitcoincash:")
	state := uint64(1)
	step := func(v byte) {
		top := state >> 35
		state = (state&0x07ffffffff)<<5 ^ uint64(v)
		for i, g := range [...]uint64{0x98f2bc8e61, 0x79b76d99e2, 0xf33e5fb3c4, 0xae2eabe2a8, 0x1e4f43e470} {
			if top&(1<<i) != 0 {
				state ^= g
			}
		}
	}
	for _, c := range "bitcoincash" {
		step(byte(c) & 31)
	}
	step(0)
	acc, bits := uint16(0), 0
	write := func(v byte) { v &= 31; step(v); out.WriteByte(alphabet[v]) }
	for _, v := range append([]byte{version}, data...) {
		acc = acc<<8 | uint16(v)
		bits += 8
		for bits >= 5 {
			bits -= 5
			write(byte(acc >> bits))
		}
	}
	if bits > 0 {
		write(byte(acc << (5 - bits)))
	}
	for i := 0; i < 8; i++ {
		step(0)
	}
	state ^= 1
	for i := 7; i >= 0; i-- {
		out.WriteByte(alphabet[(state>>(5*i))&31])
	}
	return out.String()
}

func cashOutputDetail(o cashOutput) (map[string]any, error) {
	value, err := strconv.ParseUint(o.Value, 10, 64)
	if err != nil || value > 21000000*100000000 {
		return nil, badBCH
	}
	s := cashHash(o.Script)
	kind, address := "other", ""
	switch {
	case len(s) == 50 && strings.HasPrefix(s, "76a914") && strings.HasSuffix(s, "88ac"):
		kind, address = "P2PKH", cashAddress(0, s[6:46])
	case len(s) == 46 && strings.HasPrefix(s, "a914") && strings.HasSuffix(s, "87"):
		kind, address = "P2SH", cashAddress(8, s[4:44])
	case len(s) == 70 && strings.HasPrefix(s, "aa20") && strings.HasSuffix(s, "87"):
		kind, address = "P2SH32", cashAddress(11, s[4:68])
	case strings.HasPrefix(s, "6a"):
		kind = "op_return"
	}
	result := map[string]any{"value": value, "scriptpubkey_type": kind, "script": s}
	if address != "" {
		result["scriptpubkey_address"] = address
	}
	if o.Category != "" {
		id := cashHash(o.Category)
		if !validHash(id) {
			return nil, badBCH
		}
		if _, err := strconv.ParseUint(o.Amount, 10, 63); err != nil {
			return nil, badBCH
		}
		result["category"] = id
		if asset, known := cashAssets[id]; known {
			result["asset"] = asset
		}
		result["tokenAmount"] = o.Amount
		if o.Capability != "" {
			result["capability"] = o.Capability
			result["commitment"] = cashHash(o.Commitment)
		}
	}
	return result, nil
}

func cashDetails(t cashTx, out map[string]any) error {
	if t.InputCount != len(t.Inputs) || t.OutputCount != len(t.Outputs) || len(t.Outputs) == 0 || len(t.Inputs) == 0 {
		return badBCH
	}
	inputs := make([]map[string]any, len(t.Inputs))
	outputs := make([]map[string]any, len(t.Outputs))
	spends := make([]map[string]any, len(t.Outputs))
	var inTotal, outTotal uint64
	for i, in := range t.Inputs {
		if in.Index != i {
			return badBCH
		}
		obj := map[string]any{"sequence": in.Sequence, "is_coinbase": t.Coinbase, "unlocking": cashHash(in.Unlock)}
		if !t.Coinbase {
			if !validHash(cashHash(in.Hash)) || in.Previous == nil {
				return badBCH
			}
			prev, err := cashOutputDetail(*in.Previous)
			if err != nil {
				return err
			}
			obj["prevout"] = prev
			obj["txid"] = cashHash(in.Hash)
			obj["vout"] = in.Vout
			inTotal += prev["value"].(uint64)
			if app := cashProtocol(in); app != "" {
				obj["protocol"] = app
			}
		}
		inputs[i] = obj
	}
	for i, o := range t.Outputs {
		if o.Index != i {
			return badBCH
		}
		detail, err := cashOutputDetail(o)
		if err != nil {
			return err
		}
		switch {
		case len(o.Spenders) == 1:
			spend := o.Spenders[0]
			if id := cashHash(spend.Transaction.Hash); validHash(id) {
				spends[i] = map[string]any{"spent": true, "txid": id, "vin": spend.Index}
			}
		case o.Spenders != nil && len(o.Spenders) == 0 && detail["scriptpubkey_type"] != "op_return":
			spends[i] = map[string]any{"spent": false}
		}
		outputs[i] = detail
		outTotal += detail["value"].(uint64)
	}
	if strconv.FormatUint(outTotal, 10) != t.Value || (!t.Coinbase && (inTotal < outTotal || inTotal-outTotal != t.Fee)) {
		return badBCH
	}
	out["spends"] = spends
	out["vin"] = inputs
	out["vout"] = outputs
	out["version"] = t.Version
	out["locktime"] = t.Locktime
	return nil
}
