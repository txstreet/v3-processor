package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestCashInventory(t *testing.T) {
	var n cashNode
	id := strings.Repeat("a", 64)
	raw := `{"unconfirmed_transaction_count":"1","unconfirmed_transactions":[{"transaction":{"hash":"\\x` + id + `","size_bytes":"220","fee_satoshis":"330","output_value_satoshis":"100","outputs":[{"locking_bytecode":"\\x6a01"},{"token_category":"\\x01"}]}}]}`
	if err := json.Unmarshal([]byte(raw), &n); err != nil {
		t.Fatal(err)
	}
	s, err := n.snapshot()
	if err != nil || s.Total != 1 || s.IDs[0] != id || s.Pending[0].Fee != 1.5 || s.Pending[0].Activity != "cashtokens" {
		t.Fatalf("snapshot %+v %v", s, err)
	}
	n.Pending[0].Transaction.Outputs = n.Pending[0].Transaction.Outputs[:1]
	tx, err := n.Pending[0].tx()
	if err != nil || tx.Activity != "op-return" {
		t.Fatal(tx, err)
	}
	n.Count = 2
	if _, err = n.snapshot(); err == nil {
		t.Fatal("accepted partial snapshot")
	}
	n.Pending = append(n.Pending, n.Pending[0])
	if _, err = n.snapshot(); err == nil {
		t.Fatal("accepted duplicate")
	}
	n.Count = 1
	n.Pending = n.Pending[:1]
	n.Pending[0].Transaction.Coinbase = true
	if _, err = n.snapshot(); err == nil {
		t.Fatal("accepted pending coinbase")
	}
}

func TestCashHouses(t *testing.T) {
	var tx cashTx
	if err := json.Unmarshal([]byte(`{"outputs":[{},{}]}`), &tx); err != nil {
		t.Fatal(err)
	}
	for script, want := range map[string]string{"6a0446555a002001": "cashfusion", "6a04534c50000101": "slp", "6a026d020141": "memo", "6a026dff0141": "op-return", "6a0846555a0001020304": "op-return", "76a914": "payments"} {
		tx.Outputs[0].Script = `\x` + script
		if got := cashActivity(tx); got != want {
			t.Errorf("%s got %s, want %s", script, got, want)
		}
	}
	tx.Outputs[0].Category = "other"
	tx.Outputs[1].Category = `\x` + paryonCategory
	if cashActivity(tx) != "paryon" {
		t.Fatal("missed exact category after generic token")
	}
	tx.Coinbase = true
	if cashActivity(tx) != "coinbase" {
		t.Fatal("misclassified coinbase")
	}
}

func TestCashColdStart(t *testing.T) {
	var calls atomic.Int32
	id := strings.Repeat("a", 64)
	header := cashBlock{Hash: id, Height: 123, Timestamp: 1600000000, Parent: strings.Repeat("b", 64), Count: 1, Size: 300}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q struct{ Query string }
		if json.NewDecoder(r.Body).Decode(&q) != nil {
			t.Error("invalid GraphQL request")
			return
		}
		cold := calls.Add(1) == 1
		if strings.Contains(q.Query, "latest:block") != cold {
			t.Error("unexpected full block query")
		}
		data := cashData{Block: []cashBlock{header}}
		if cold {
			b := header
			b.Transactions = []cashRow{{Transaction: cashTx{Hash: strings.Repeat("c", 64), Coinbase: true, Size: 220, Value: "100"}}}
			data.Latest = []cashBlock{b}
		}
		json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()
	t.Setenv("TXSTREET_BCH_GRAPH", srv.URL)
	b, e := cashLatest(nil)
	if e != nil || b.ID != id || len(b.Rows) != 1 || calls.Load() != 1 {
		t.Fatalf("cold load %v %v", b, e)
	}
	again, e := cashLatest(b)
	if e != nil || again != b || calls.Load() != 2 {
		t.Fatal("unchanged tip should reuse the map")
	}
}

// Guanaco v1 contracts in fee level order, using the same owner for each tier.
func TestCashGuanacoFeeTiers(t *testing.T) {
	const prefix = "746376a9141bd2fcaceb16b99b4059527cdc8c39fa33547db088ac67c0d1c0ce88c25288c0cdc0c788c0c6c0cc9490"
	const suffix = "96765a96c48cc09476cc5279a269cd1976a914748e3dffdc1ab726e8d7d8d381e56034871fe62388ac8894c0c6c0d095c0cc527994c0d395a17768"
	for _, tt := range []struct {
		tier, fee, lock string
	}{
		{"0.01%", "021027", "aa20ba1dc10343d57aed6a7e5da244c86310203860cf495bd9e14e1d03a52297175187"},
		{"0.05%", "5595021027", "aa20166a7c73ca193ba407b2a79ffb5d2d27904eacd968f0d22f8b6e8c49adecc47e87"},
		{"0.3%", "539502e803", "aa2073b032b12986a15902a2a58090bf44270a937a8321bdaaf4cb4881823d2f124087"},
		{"1%", "0164", "aa2084ecc063204d930ba50cc372801d53c02d7dbddc7e25655ef82b3eecaf55a12487"},
		{"0.1%", "02e803", "aa20eeb76f3f1739aac1b6cb772afee7d4c520a6e4aa6a8ff2b9dd4da66ff2b04d3f87"},
		{"0.2%", "529502e803", "aa20709a0e956acc4fa48fccfa7103820449280ea78d86c8fe6ed0c4fcf5686f68a387"},
		{"0.5%", "559502e803", "aa2047ad2a347c3a828fb968b66f64768309016d40c7870791f4d441cd52e47ea0bc87"},
	} {
		program := prefix + tt.fee + suffix
		in := cashInput{
			Unlock:   fmt.Sprintf("4c%02x%s", len(program)/2, program),
			Previous: &cashOutput{Script: tt.lock, Category: "77aa5d9f19f2b60f"},
		}
		if got := cashProtocol(in); got != "guanaco" {
			t.Errorf("Guanaco %s: got %q", tt.tier, got)
		}
		tx := cashTx{Inputs: []cashInput{in}, Outputs: []cashOutput{*in.Previous, {Script: keplerFee, Value: "5538"}}}
		if cashActivity(tx) != "kepler" {
			t.Errorf("missing Kepler priority for %s", tt.tier)
		}
		tx.Outputs = tx.Outputs[:1]
		if cashActivity(tx) != "guanaco" {
			t.Errorf("misattributed direct swap for %s", tt.tier)
		}
	}
}

// Live protocol fixtures. Neither a familiar token nor a copy of the
// signature inside arbitrary user data should identify an application.
func TestCashContractDoors(t *testing.T) {
	cauldron := cashInput{Unlock: "44746376a91414c6deb86ae32745609b92bbffeab277460dd14d88ac67c0d1c0ce88c25288c0cdc0c788c0c6c0d095c0c6c0cc9490539502e80396c0cc7c94c0d3957ca268", Previous: &cashOutput{Script: "aa203ad77e7a68a924669f8f195263c9c17e4e449d01dc222f4d3e551d3f83fc519a87", Category: "774a783a8c84775136e6199722d240ebcdd1718f5d5b299f7f12e25c2697b286"}}
	guanaco := cashInput{Unlock: "4c6d746376a9141bd2fcaceb16b99b4059527cdc8c39fa33547db088ac67c0d1c0ce88c25288c0cdc0c788c0c6c0cc949002102796765a96c48cc09476cc5279a269cd1976a914748e3dffdc1ab726e8d7d8d381e56034871fe62388ac8894c0c6c0d095c0cc527994c0d395a17768", Previous: &cashOutput{Script: "aa20ba1dc10343d57aed6a7e5da244c86310203860cf495bd9e14e1d03a52297175187", Category: "77aa5d9f19f2b60f"}}
	tx := cashTx{Inputs: []cashInput{cauldron, guanaco}, Outputs: []cashOutput{{Category: paryonCategory}}}
	if cashActivity(tx) != "cauldron" {
		t.Fatal("wrong contract priority")
	}
	tx.Inputs[0].Unlock = "01ff" + cauldron.Unlock
	if cashActivity(tx) != "cauldron" {
		t.Fatal("other pushes before program")
	}
	tx.Inputs[0].Unlock = cauldron.Unlock + "00"
	if cashActivity(tx) != "guanaco" {
		t.Fatal("match was not the final push")
	}
	tx.Inputs[1].Unlock = cauldron.Unlock
	if cashActivity(tx) != "paryon" {
		t.Fatal("accepted mismatched program")
	}
	tx.Inputs = []cashInput{{Previous: &cashOutput{Category: moriaCategory}}}
	tx.Outputs = nil
	if cashActivity(tx) != "moria" {
		t.Fatal("missing spent token")
	}
	for _, raw := range []string{"", "4c", "4d01", "4e000000ff", "af", "02ff", "gg"} {
		cauldron.Unlock = raw
		if cashProtocol(cauldron) != "" {
			t.Error("invalid push matched", raw)
		}
	}
}
func TestCashDetail(t *testing.T) {
	const hash = "f5bf48b397dae70be82b3cca4793f8eb2b6cdac9"
	if a := cashAddress(0, hash); a != "bitcoincash:qr6m7j9njldwwzlg9v7v53unlr4jkmx6eylep8ekg2" {
		t.Fatal(a)
	}
	var tx cashTx
	if err := json.Unmarshal([]byte(`{"input_count":"1","output_count":"1","inputs":[{"outpoint_transaction_hash":"`+paryonCategory+`","outpoint":{"value_satoshis":"1000"}}],"outputs":[{"value_satoshis":"800","token_category":"`+paryonCategory+`","fungible_token_amount":"9007199254740993","nonfungible_token_capability":"mutable","nonfungible_token_commitment":"\\xab12","spent_by":[{"transaction":{"hash":"`+moriaCategory+`"}}]}],"output_value_satoshis":"800","fee_satoshis":"200"}`), &tx); err != nil {
		t.Fatal(err)
	}
	result := map[string]any{}
	if e := cashDetails(tx, result); e != nil {
		t.Fatal(e)
	}
	o := result["vout"].([]map[string]any)[0]
	if o["commitment"] != "ab12" || o["tokenAmount"] != "9007199254740993" || result["spends"].([]map[string]any)[0]["txid"] != moriaCategory {
		t.Fatal(result)
	}
	tx.Fee++
	if cashDetails(tx, result) == nil {
		t.Fatal("wrong fee")
	}
	tx.Fee--
	tx.Inputs[0].Previous = nil
	if cashDetails(tx, result) == nil {
		t.Fatal("missing prevout")
	}
}
func TestCashPendingParents(t *testing.T) {
	parent := cashTx{Hash: paryonCategory, Size: 200, Value: "1010"}
	child := cashTx{Hash: moriaCategory, Size: 300, Value: "600", Inputs: []cashInput{{Hash: parent.Hash}, {Hash: parent.Hash}, {Hash: strings.Repeat("f", 64)}}}
	n := cashNode{Count: 2, Pending: []cashRow{{Transaction: child}, {Transaction: parent}}}
	s, err := n.snapshot()
	if err != nil || len(s.Pending[0].Parents) != 1 || s.Pending[0].Parents[0] != parent.Hash {
		t.Fatal(s, err)
	}
}
func TestCashReviewedAssets(t *testing.T) {
	tx := cashTx{Outputs: []cashOutput{{Category: delphiCategory}}}
	if cashActivity(tx) != "delphi" {
		t.Fatal("oracle")
	}
	tx.Outputs = append(tx.Outputs, cashOutput{Category: moriaCategory})
	if cashActivity(tx) != "moria" {
		t.Fatal("oracle masked loan")
	}
	for id, asset := range cashAssets {
		if !validHash(id) || asset.Name == "" {
			t.Fatal(id, asset)
		}
		o, err := cashOutputDetail(cashOutput{Category: id, Value: "1000", Amount: "123456"})
		if err != nil || o["asset"] != asset {
			t.Fatal(id, err)
		}
	}
	if cashAssets[moriaCategory].Decimals != 6 || cashAssets[moriaV1].Decimals != 2 {
		t.Fatal("Moria versions mixed")
	}
}
