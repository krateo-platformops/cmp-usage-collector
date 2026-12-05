// fake-showback: the ingest side of showback's POST /v1/usage, for the kind proof. It validates
// like showback does (unknown fields refused, required fields) and writes every well-formed
// request, whatever the answer, to a JSON-lines log for the proof to assert on. -fail-first N
// answers the first N requests 503, to force a retry of the same records.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:18081", "listen address")
	logPath := flag.String("log", "showback.jsonl", "request log (JSON lines)")
	failFirst := flag.Int("fail-first", 0, "answer the first N POSTs with 503")
	flag.Parse()
	f, err := os.Create(*logPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var mu sync.Mutex
	posts := 0
	enc := json.NewEncoder(f)
	http.HandleFunc("/v1/usage", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		posts++
		var recs []showback.UsageRecord
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&recs); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for i, rec := range recs {
			if err := rec.Validate(); err != nil {
				http.Error(w, fmt.Sprintf("record %d: %v", i, err), http.StatusBadRequest)
				return
			}
		}
		status := http.StatusAccepted
		if posts <= *failFirst {
			status = http.StatusServiceUnavailable
		}
		_ = enc.Encode(map[string]any{"post": posts, "status": status, "records": recs})
		w.WriteHeader(status)
	})
	fmt.Fprintln(os.Stderr, "fake-showback listening on", *addr)
	srv := &http.Server{Addr: *addr, ReadHeaderTimeout: 10 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
