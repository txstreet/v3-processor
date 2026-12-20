package main

import (
	"strings"
	"testing"
)

func TestRegistry(t *testing.T) {
	id := "0x" + strings.Repeat("a", 40)
	list := contracts([]token{{nil, 1, id, "TEST", ""}, {nil, 1, "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "FAKE", ""}, {nil, 10, "0x" + strings.Repeat("b", 40), "TEST", ""}, {nil, 1, "bad", "BAD", ""}})
	if list[id].Name != "TEST" || len(list) != len(contracts(nil))+1 || list["0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"].House != "usdc" {
		t.Fatal(list)
	}
	if callSelector("0xA9059cbb0012") != "0xa9059cbb" || callSelector("0x") != "empty" || callSelector("0x123") != "" {
		t.Fatal("selector")
	}
}
func TestLitecoinPool(t *testing.T) {
	id := strings.Repeat("a", 64)
	responses(t, `["`+id+`"]`, `[{"nTx":1,"blockVSize":155}]`)
	pool, err := utxoPool(ltcBase)
	if err != nil || pool.Total != 1 || pool.IDs[0] != id || pool.Blocks[0].Count != 1 {
		t.Fatal(pool, err)
	}
}

func TestTokenLogos(t *testing.T) {
	logo := "https://coin-images.coingecko.com/coins/images/1/large/a.png?123"
	weth := "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
	entry := contracts([]token{{nil, 1, weth, "ALT", logo}})[weth]
	if entry.Name != "Wrapped Ether" || entry.LogoURI != logo {
		t.Fatal(entry)
	}
	for _, raw := range []string{"data:image/svg+xml,abc", "http://assets.coingecko.com/a.png", "https://assets.coingecko.com.example.com/a.png", "https://u@assets.coingecko.com/x", "https://raw.githubusercontent.com/other/repo/a.png"} {
		if logoURI(raw) != "" {
			t.Fatal(raw)
		}
	}
}
