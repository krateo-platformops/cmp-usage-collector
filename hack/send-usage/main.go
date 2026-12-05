// send-usage posts one usage record through the collector's own showback client (the same
// Bearer-token code the collector runs). It is a test tool for hack/kind/e2e-authz.sh: the
// token file is read by the client on every call, and its content is never printed.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

func main() {
	url := flag.String("url", "", "showback base URL")
	tokenFile := flag.String("token-file", "", "projected ServiceAccount token")
	source := flag.String("source", "cmp-usage-collector", "record source ('' = none)")
	resource := flag.String("resource", "r", "resourceId")
	flag.Parse()

	ws := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rec := showback.UsageRecord{
		Org: "o", Tenant: "t", Blueprint: "b", ResourceID: *resource, Metric: "m", Unit: "u", Quantity: 1,
		WindowStart: ws, WindowEnd: ws.Add(time.Hour), Source: *source,
	}
	rec.RecordID = showback.RecordID(rec.Source, rec.Org, rec.Tenant, rec.Blueprint, rec.ResourceID, rec.Metric, ws)
	c := &showback.Client{BaseURL: *url, TokenFile: *tokenFile, HTTP: &http.Client{Timeout: 15 * time.Second}}
	if err := c.Post(context.Background(), []showback.UsageRecord{rec}); err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}
	fmt.Println("accepted")
}
