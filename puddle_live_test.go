package main

import (
	"github.com/gorilla/websocket"
	"net/http"
	"os"
	"testing"
	"time"
)

func TestPuddleLive(t *testing.T) {
	if os.Getenv("CHECK_PUDDLE") != "1" {
		t.Skip()
	}
	c, _, err := websocket.DefaultDialer.Dial(puddleURL, http.Header{"X-Puddle-Key": []string{puddleKey()}})
	if err != nil {
		t.Fatal("connection unavailable")
	}
	defer c.Close()
	c.SetReadDeadline(time.Now().Add(8 * time.Second))
	valid := 0
	for i := 0; i < 20; i++ {
		_, raw, e := c.ReadMessage()
		if e != nil {
			t.Fatal("read failed")
		}
		if _, ok := decodePuddle(raw); ok {
			valid++
		}
	}
	if valid == 0 {
		t.Fatal("no pending transactions decoded")
	}
	t.Logf("Decoded %d of 20 records", valid)
}
