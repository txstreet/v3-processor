package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"
)

func TestKeplerActivity(t *testing.T) {
	fee := cashOutput{Script: keplerFee, Value: "5472"}
	chat := cashOutput{Script: "6a084b323242434841540101024869"}
	account := cashOutput{Script: "6a040101010103626f6215011111111111111111111111111111111111111111"}
	leader := cashOutput{Script: "aa20dbfa4679b7523df613862cfc957f9137669349d057b4fba76c406b0caced3f1e87"}
	follower := cashOutput{Script: "aa20415bda255f1eae3203bd3756318bbd188aa9b0d3f4b2011db56c300733b2250c87"}
	for _, tc := range []struct {
		name  string
		tx    cashTx
		match bool
	}{
		{"chat", cashTx{Outputs: []cashOutput{chat, fee}}, true},
		{"registration", cashTx{Outputs: []cashOutput{account, fee}}, true},
		{"relay funded invoice", cashTx{Outputs: []cashOutput{{Script: keplerTreasury}, {Value: "29472"}}}, true},
		{"fund deposit", cashTx{Outputs: []cashOutput{leader, follower}}, true},
		{"fund spend without fee", cashTx{Inputs: []cashInput{{}, {Previous: &follower}}}, true},
		{"coinbase", cashTx{Coinbase: true, Outputs: []cashOutput{leader}}, false},
		{"ordinary payment", cashTx{Outputs: []cashOutput{fee}}, false},
		{"external registration", cashTx{Outputs: []cashOutput{account}}, false},
		{"dust", cashTx{Outputs: []cashOutput{chat, {Script: keplerFee, Value: "545"}}}, false},
		{"missing value", cashTx{Outputs: []cashOutput{chat, {Script: keplerFee}}}, false},
		{"resource transfer", cashTx{Outputs: []cashOutput{{Category: "dbaabe38e5c16f938bb5bd2d116f485e412d5ed178675c9caac1bcb94125ee99"}, fee}}, false},
		{"token on fee", cashTx{Outputs: []cashOutput{chat, {Script: keplerFee, Value: "5472", Category: paryonCategory}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := cashActivity(tc.tx); (got == "kepler") != tc.match {
				t.Fatal(got)
			}
		})
	}
}

// Same badge covenant with a different category. Recompute the P2SH32
// commitment even for negative tests so they exercise template matching.
func TestKeplerRotation(t *testing.T) {
	script, err := hex.DecodeString("1976a914a9d0de551ff3dcd2890a68d7fc530c5748b65fa088ac2000000000000000000000000000000000000000000000000000000000000000002103f575fb4f5acf77beecea3dbfa5d35e3d8176e2614d81ce1e57a8fe31e025185fc0009cc2529c9a69c352a2c359a19a69c4539d00ce52798800d0009c00cf8277579c9a6900c602e8039d51c7760376a914527901177f75537f777e0288ac7e88516576c39f766b6376c752798876ce00888b686c91667500cd788700cc02e8039c9a6900d1537a8700d3009c9a6900d200cf8851cd537a8751d100879a6951cc022202a251cc03a08601a19a6952cd8752d100879a6952cc022202a269ac")
	if err != nil {
		t.Fatal(err)
	}
	protocol := func() string {
		h := sha256.Sum256(script)
		lock := fmt.Sprintf("aa20%x87", sha256.Sum256(h[:]))
		return cashProtocol(cashInput{Previous: &cashOutput{Script: lock}, Unlock: fmt.Sprintf("4c%02x%x", len(script), script)})
	}
	script[27] = 1
	if protocol() != "kepler" {
		t.Fatal("new badge category")
	}
	script[4] ^= 1
	if protocol() != "" {
		t.Fatal("wrong fee recipient")
	}
	script[4] ^= 1
	script[len(script)-1] ^= 1
	if protocol() != "" {
		t.Fatal("different program")
	}
}
