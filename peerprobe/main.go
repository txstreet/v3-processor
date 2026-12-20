// Peerprobe runs beside a live TxStreet processor. It never writes to the
// processor or sends a peer's untrusted observations to the street.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/common"
	_ "modernc.org/sqlite"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func openJournal(path string) (*sql.DB, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: filepath.ToSlash(abs), RawQuery: "mode=ro&_pragma=busy_timeout(2000)"}
	db, err := sql.Open("sqlite", u.String())
	if err == nil {
		db.SetMaxOpenConns(1)
	}
	return db, err
}

func run() error {
	dir := os.Getenv("TXSTREET_DATA")
	if dir == "" {
		dir = "../data"
	}
	file := flag.String("db", filepath.Join(dir, "processor.sqlite"), "live processor journal, opened read-only")
	duration := flag.Duration("duration", 2*time.Minute, "listening time including discovery (30s to 30m)")
	peers := flag.Int("peers", 3, "maximum outbound peers (1 to 6)")
	budget := flag.Int64("mib", 32, "stop after this many MiB of peer TCP payload (1 to 256)")
	emit := flag.Bool("stream", false, "also emit signed transaction observations as NDJSON on stdout")
	flag.Parse()
	if *duration < 30*time.Second || *duration > 30*time.Minute || *peers < 1 || *peers > 6 || *budget < 1 || *budget > 256 || flag.NArg() != 0 {
		return errors.New("invalid probe options, see -help")
	}
	db, err := openJournal(*file)
	if err != nil {
		return err
	}
	defer db.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()
	n := &network{db: db, obs: &observations{seen: map[common.Hash]observation{}}, stop: cancel, limit: *budget << 20}
	if *emit {
		n.obs.stream = newStream(os.Stdout)
	}
	start := time.Now()
	srv, err := n.start(*peers)
	if err != nil {
		return err
	}
	log.Printf("Observing Ethereum mainnet for %s, up to %d peers and %d MiB", *duration, *peers, *budget)
	ticks := time.NewTicker(10 * time.Second)
	defer ticks.Stop()
	var heap uint64
	sample := func() {
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		heap = max(heap, mem.HeapAlloc)
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-ticks.C:
			sample()
			n.obs.Lock()
			log.Printf("dials=%d active=%d hashes=%d signed=%d TCP=%d KiB", n.dials.Load(), n.active.Load(), len(n.obs.seen), n.obs.bodies, (n.down.Load()+n.up.Load())>>10)
			n.obs.Unlock()
		}
	}
	end := time.Now()
	srv.Stop()
	sample()
	o := n.obs
	result := map[string]any{
		"kind": "eth.peer.report", "fromMs": start.UnixMilli(), "toMs": end.UnixMilli(), "dials": n.dials.Load(), "sessions": n.sessions.Load(),
		"sessionsWithGossip": n.productive.Load(), "readEnds": n.ended.Load(), "rejectedPackets": n.rejected.Load(),
		"tcpBytesIn": n.down.Load(), "tcpBytesOut": n.up.Load(), "budgetReached": n.down.Load()+n.up.Load() >= n.limit,
		"peakSampledHeapBytes": heap, "uniqueHashes": len(o.seen), "signedBodies": o.bodies, "requestedHashes": o.requests, "droppedAtCapacity": o.dropped,
	}
	if o.stream != nil {
		close(o.stream.queue)
		select {
		case err := <-o.stream.done:
			if err != nil {
				return err
			}
		case <-time.After(2 * time.Second):
			return errors.New("stream consumer stalled")
		}
		result["streamDropped"] = o.stream.dropped.Load()
	}
	if o.bodies > 0 {
		// Allow the collector to commit pending arrivals and recent blocks.
		time.Sleep(5 * time.Second)
		stats, err := compare(db, o.seen, start.UnixMilli(), end.UnixMilli())
		if err != nil {
			return err
		}
		result["comparison"] = stats
	}
	if err = json.NewEncoder(os.Stdout).Encode(result); err != nil {
		return err
	}
	if n.sessions.Load() == 0 {
		return fmt.Errorf("no Ethereum handshake after %d dials, check DNS and outbound peer TCP connectivity", n.dials.Load())
	}
	if o.bodies == 0 {
		return errors.New("no signed transactions observed")
	}
	return nil
}
