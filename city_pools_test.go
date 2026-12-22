package main

import "testing"

func TestCityInventoryUnits(t *testing.T) {
	sats, litoshis := 1.25, 2.5
	row := cityCoin{S: 225, Tot: "0.01234", Spb: &sats, Lpb: &litoshis}
	for chain, want := range map[string]float64{"btc": sats, "bch": sats, "ltc": litoshis} {
		s, err := cityInventory(chain, []cityCoin{row})
		if err != nil || len(s.Pending) != 1 || s.Pending[0].Fee != want || !s.Pending[0].Rounded || s.Pending[0].Amount != "1234000" {
			t.Fatalf("%s: %+v %v", chain, s, err)
		}
	}
	row.Spb = nil
	if _, err := cityInventory("btc", []cityCoin{row}); err == nil {
		t.Fatal("accepted missing fee rate")
	}
	row.Tot = "0.000000001"
	if _, err := cityInventory("ltc", []cityCoin{row}); err == nil {
		t.Fatal("accepted fractional atomic unit")
	}
}
