// loadgen drives concurrent transfers against a running PayLedger API and
// verifies the books afterwards: system drift must be zero and the two
// load wallets' balances must sum to the funded amount. It prints the
// measured throughput and latency - whatever they actually are.
//
// Usage:
//
//	go run ./loadgen -url http://localhost:8000 -n 2000 -c 32
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type walletResp struct {
	ID           int    `json:"id"`
	BalancePaise int64  `json:"balance_paise"`
	Kind         string `json:"kind"`
}

type transferResp struct {
	ID       int  `json:"id"`
	Replayed bool `json:"replayed"`
}

type driftResp struct {
	DriftPaise int64 `json:"drift_paise"`
}

func post(c *http.Client, url string, body any, idemKey string, out any) (int, error) {
	b, _ := json.Marshal(body)
	req, err := http.NewRequest("POST", url, bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("%s", data)
	}
	return resp.StatusCode, json.Unmarshal(data, out)
}

func get(c *http.Client, url string, out any) error {
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(out)
}

func main() {
	base := flag.String("url", "http://localhost:8000", "PayLedger base URL")
	n := flag.Int("n", 2000, "number of transfers")
	conc := flag.Int("c", 32, "concurrent workers")
	amount := flag.Int64("amount", 100, "paise per transfer")
	replayPct := flag.Int("replays", 5, "percent of transfers replayed with the same key")
	flag.Parse()

	c := &http.Client{Timeout: 30 * time.Second}

	var a, b walletResp
	if _, err := post(c, *base+"/wallets", map[string]string{"owner": "loadgen-a"}, "", &a); err != nil {
		panic(err)
	}
	if _, err := post(c, *base+"/wallets", map[string]string{"owner": "loadgen-b"}, "", &b); err != nil {
		panic(err)
	}
	total := int64(*n) * *amount
	var fund transferResp
	if _, err := post(c, *base+"/transfers", map[string]any{
		"from_wallet": 1, "to_wallet": a.ID, "amount_paise": total, "memo": "loadgen float",
	}, fmt.Sprintf("loadgen-fund-%d", time.Now().UnixNano()), &fund); err != nil {
		panic(err)
	}
	fmt.Printf("funded wallet %d with %d paise (transfer %d)\n", a.ID, total, fund.ID)

	keys := make([]string, *n)
	for i := range keys {
		keys[i] = fmt.Sprintf("loadgen-%d-%05d", fund.ID, i)
	}
	// Reuse the first replayPct% of keys at the tail end: those must come
	// back as replays, not new charges.
	for i := 0; i < *n*(*replayPct)/100; i++ {
		keys[*n-1-i] = keys[i]
	}

	var ok, replays, errs int64
	lat := make([]time.Duration, *n)
	var idx atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(idx.Add(1) - 1)
				if i >= *n {
					return
				}
				t0 := time.Now()
				var tr transferResp
				_, err := post(c, *base+"/transfers", map[string]any{
					"from_wallet": a.ID, "to_wallet": b.ID, "amount_paise": *amount,
				}, keys[i], &tr)
				lat[i] = time.Since(t0)
				if err != nil {
					atomic.AddInt64(&errs, 1)
					continue
				}
				if tr.Replayed {
					atomic.AddInt64(&replays, 1)
				}
				atomic.AddInt64(&ok, 1)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	// Verify the books.
	var da, db walletResp
	if err := get(c, fmt.Sprintf("%s/wallets/%d", *base, a.ID), &da); err != nil {
		panic(err)
	}
	if err := get(c, fmt.Sprintf("%s/wallets/%d", *base, b.ID), &db); err != nil {
		panic(err)
	}
	var drift driftResp
	if err := get(c, *base+"/internal/drift", &drift); err != nil {
		panic(err)
	}

	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p95 := lat[int(float64(*n)*0.95)-1]
	wantReplays := int64(*n * (*replayPct) / 100)

	fmt.Printf("\n%d transfers in %s with c=%d\n", *n, elapsed.Round(time.Millisecond), *conc)
	fmt.Printf("tps:            %.1f\n", float64(*n)/elapsed.Seconds())
	fmt.Printf("p95 latency:    %s\n", p95.Round(time.Millisecond))
	fmt.Printf("errors:         %d\n", errs)
	fmt.Printf("replays:        %d (want %d)\n", replays, wantReplays)
	fmt.Printf("balance a:      %d (want %d)\n", da.BalancePaise, *amount*int64(*replayPct)*int64(*n)/100)
	fmt.Printf("balance b:      %d\n", db.BalancePaise)
	fmt.Printf("a+b:            %d (want %d)\n", da.BalancePaise+db.BalancePaise, total)
	fmt.Printf("system drift:   %d (want 0)\n", drift.DriftPaise)

	if errs != 0 || drift.DriftPaise != 0 || da.BalancePaise+db.BalancePaise != total || replays != wantReplays {
		panic("BOOKS DO NOT BALANCE - see above")
	}
	fmt.Println("books balanced: zero drift, exact conservation, replays deduplicated")
}
