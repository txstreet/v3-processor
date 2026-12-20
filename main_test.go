package main

import "testing"

func TestScenario(t *testing.T) {
	for _, c := range []string{"eth", "btc"} {
		rows := scenario(c)
		if len(rows) != 120 || rows[0].ID != c+"-001" || rows[119].ID != c+"-120" {
			t.Fatal(c)
		}
		for _, r := range rows {
			if r.Fee < 1 || r.Fee > 89 || r.Size < 1 || r.Size > 5 {
				t.Fatal(r)
			}
		}
	}
}
