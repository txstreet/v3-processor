package main

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
)

// Public mainnet locking bytecodes from www.kepler22b.xyz. Never match
// the administrator's personal address or a resource category by itself.
const keplerFee = "76a914a9d0de551ff3dcd2890a68d7fc530c5748b65fa088ac"
const keplerTreasury = "aa20b0eab9f183b42e7a55b6ee82a3158a420a146735c09f5970e0c305ab5c9fb40187"

func keplerFund(lock string) bool {
	switch lock {
	case keplerTreasury,
		"aa208ce56c67b08bcf6a75086758e99a45ffb5afdcf38f61dc14f8174659866d2a2a87", // game
		"aa20d4b5364be55b919872262aece779539ea4a9cbbf24f54b8a02d54a5b1eb4362787", // unified
		"aa20e78c0cb03602aec14d6c6c06c61826b939733925164dcd2ae9b5390fdea2852a87", // pooled V1
		"aa206151f137e550b405310b148705d82b0ae46b75620b05de2e5cadadbf1425843f87",
		"aa20947209410f208bc5652a5622ce51c7e533d9dc7f529d27d48490d3f1eca20a2087", // maintenance V2
		"aa204a6d69fed7e9787fefd2c0778e510d6afe73854e82642331bb41a2993143f1cd87",
		"aa20dbfa4679b7523df613862cfc957f9137669349d057b4fba76c406b0caced3f1e87", // rotated leader
		"aa20415bda255f1eae3203bd3756318bbd188aa9b0d3f4b2011db56c300733b2250c87", // rotated follower
		"aa20f9d5661b2d930df2fec42471b35b7fd6835d31578db25d443cc3fb1b7636508987", // atomic pack vaults
		"aa2019f746a7f493745429c0c5f7db44219c12ab79ea3715d8f6f4b0f30fdf91b52287",
		"aa206bb539d3a2db7d3c17194f90ecc536106a96b41e8fba651256dd75aa1a383b6d87",
		"aa20630c5119935fde27bdc284b6c75bea63f670d3b7d8ab73173136a85d3fd1ebbc87":
		return true
	}
	return false
}

// For new deployments, match the complete compiled covenant body after
// checking the public constructor pins. cashProtocol already verified
// the revealed program against the spent P2SH32 output. Only validator
// keys and badge categories vary. A stand-alone follower needs a new pin.
func keplerProgram(script []byte) bool {
	if len(script) <= 93 {
		return false
	}
	const fee = "14a9d0de551ff3dcd2890a68d7fc530c5748b65fa0"
	const admin = "14c2c9cf3dfe4544d58ba1f07604e484238b587522"
	var key int
	var digest string
	switch script[0] {
	case 20:
		if len(script) <= 112 {
			return false
		}
		switch {
		case hex.EncodeToString(script[:43]) == fee+admin+"21":
			key, digest = 43, "c3b279b01d2198e168315094ac82b2984ab23715c5ac7165d6b9a96cac9172d9"
		case hex.EncodeToString(script[:79]) == admin+fee+"23"+keplerTreasury+"21":
			key, digest = 79, "0e56df50d08900a4b64fa2bb83466bc66c79f5593bee186baf4524ab8c7d05ee"
		default:
			return false
		}
	case 25:
		if hex.EncodeToString(script[:27]) != "19"+keplerFee+"20" || script[59] != 33 {
			return false
		}
		key, digest = 60, "6b62c061ac27c6344dd5630c26515fe647d4f29efc79ed943600a4328416e5a6"
	default:
		return false
	}
	if script[key] != 2 && script[key] != 3 {
		return false
	}
	sum := sha256.Sum256(script[key+33:])
	return hex.EncodeToString(sum[:]) == digest
}

// A cent in BCH varies by quote. Check the game's bounds and a second
// signal, never a fiat conversion or an unsolicited payment alone.
// Pack invoices (including relay funding) already pay keplerTreasury.
func keplerPayment(t cashTx, guanaco bool) bool {
	for i, o := range t.Outputs {
		lock := cashHash(o.Script)
		if keplerFund(lock) {
			return true
		}
		if lock != keplerFee || o.Category != "" {
			continue
		}
		sats, err := strconv.ParseUint(o.Value, 10, 64)
		if err != nil || sats < 546 || sats > 100000 {
			continue
		}
		if guanaco {
			return true
		}
		// Kepler places the chat or Cash Account record before the fee.
		if i == 1 {
			marker := cashHash(t.Outputs[0].Script)
			if strings.HasPrefix(marker, "6a084b32324243484154") || strings.HasPrefix(marker, "6a0401010101") {
				return true
			}
		}
	}
	return false
}
