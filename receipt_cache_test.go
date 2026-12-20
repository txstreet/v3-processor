package main

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestReceiptOrdering(t *testing.T) {
	c := new(receiptCache)
	h, a, b := "0x"+strings.Repeat("a", 64), "0x"+strings.Repeat("b", 64), "0x"+strings.Repeat("c", 64)
	frame := func(id string, gas int) []byte {
		return []byte(fmt.Sprintf(`{"txid":"%s","block_hash":"%s","block_number":16,"cumulative_gas":%d,"status":1,"logs":[{"address":"%s","topics":["%s"],"data":"ff"}]}`, id[2:], h[2:], gas, strings.Repeat("a", 40), a[2:]))
	}
	if !c.ingest(frame(b, 51000)) || !c.ingest(frame(b, 51000)) {
		t.Fatal("duplicate")
	}
	c.last = time.Time{}
	ids := []string{a, b}
	if c.match(h, 16, 51000, ids) != nil || !c.ingest(frame(a, 21000)) {
		t.Fatal("partial batch")
	}
	rows := c.match(h, 16, 51000, ids)
	if len(rows) != 2 || rows[1].GasUsed != quantity(30000) || rows[1].Logs[0].Index != "0x1" || rows[0].Logs[0].Data != "0xff" || rows[0].Logs[0].Topics[0] != a {
		t.Fatal(rows)
	}
	if c.match(h, 17, 51000, ids) != nil || c.match(h, 16, 51001, ids) != nil || c.match(h, 16, 51000, []string{b, a}) != nil {
		t.Fatal("accepted inconsistent block")
	}
}

func TestLiveReceiptSelection(t *testing.T) {
	h, a := "0x"+strings.Repeat("a", 64), "0x"+strings.Repeat("b", 64)
	block := fmt.Sprintf(`{"result":{"hash":"%s","number":"0x10","gasLimit":"0x12345","gasUsed":"0x5208","transactions":[{"hash":"%s","nonce":"0x0","from":"a","value":"0x0","gas":"0x5208","gasPrice":"0x5"}]}}`, h, a)
	responses(t, block, block, fmt.Sprintf(`{"result":[{"transactionHash":"%s","blockHash":"%s","gasUsed":"0x5208","status":"0x1"}]}`, a, h), block, `{"result":[]}`)
	for _, source := range []string{"puddle", "publicnode", "unavailable"} {
		c := new(receiptCache)
		if source == "puddle" {
			c.ingest([]byte(fmt.Sprintf(`{"txid":"%s","block_hash":"%s","block_number":16,"cumulative_gas":21000,"status":0,"logs":[]}`, a, h)))
		}
		b, err := readEVMBlock(publicRPC, "0x10", false, false, c)
		if err != nil || b.ReceiptSource != source || len(b.Rows) != 1 {
			t.Fatal(source, b, err)
		}
		tx := b.Rows[0]
		if source == "puddle" && (tx.Execution != "Reverted" || tx.Paid != "105000") || source == "publicnode" && tx.Execution != "Success" || source == "unavailable" && tx.Used != 0 {
			t.Fatal(tx)
		}
	}
}
