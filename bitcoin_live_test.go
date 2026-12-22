package main

import (
	"os"
	"testing"
	"time"
)

// One short-lived read-only socket and a normal inventory download. No DB,
// listeners, key material or dependencies on a running TxStreet instance.
func TestLiveBitcoinRecovery(t *testing.T) {
	if os.Getenv("TXSTREET_TEST_BTC") != "1" {
		t.Skip("opt-in Bitcoin feed")
	}
	h := &poolHub{btcFetch: btcPool, ready: make(chan struct{}), alwaysOn: true}
	for pass := 1; pass <= 2; pass++ {
		started := time.Now()
		c, err := h.connect()
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- h.bitcoinSession(c) }()
		var first int64
		for {
			select {
			case err := <-done:
				c.Close()
				t.Fatalf("session %d: %v", pass, err)
			case <-time.After(250 * time.Millisecond):
			}
			if time.Since(started) > 85*time.Second {
				c.Close()
				t.Fatal("timed out waiting for live Bitcoin rows")
			}
			h.Lock()
			b := h.current
			if h.stream && b != nil && len(b.rows) > 0 {
				if first == 0 {
					first = b.at
					t.Logf("session %d ready after %v: %d IDs, %d rows", pass, time.Since(started).Round(time.Millisecond), len(b.ids), len(b.rows))
				} else if b.at > first {
					packet := h.packetLocked(first)
					h.Unlock()
					if packet.Base != first {
						t.Fatal("expected a delta after the first cursor")
					}
					break
				}
			}
			h.Unlock()
		}
		c.Close()
		<-done
		h.Lock()
		h.pauseBitcoinLocked(time.Now())
		h.Unlock()
	}
}
