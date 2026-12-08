package main

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestManagementResearchOfferedRequestsSurviveQueueOverflow(t *testing.T) {
	path := t.TempDir()
	journal, err := openResearchJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	queue := make(chan researchOffer, 1)
	begin := time.Now().Add(-time.Second)
	offerResearchRequests(context.Background(), begin, 4, 25, queue, journal)
	if err := journal.close(); err != nil {
		t.Fatal(err)
	}
	if len(queue) != 1 || journal.counts["offered"] != 4 || journal.counts["admitted"] != 1 || journal.counts["unfinished"] != 3 {
		t.Fatalf("queue changed the offered denominator: %+v", journal.counts)
	}
	fp, err := os.Open(filepath.Join(path, "management_requests.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer fp.Close()
	scan := bufio.NewScanner(fp)
	offered, dropped := 0, 0
	for scan.Scan() {
		var event researchRequestEvent
		if err := json.Unmarshal(scan.Bytes(), &event); err != nil {
			t.Fatal(err)
		}
		if event.Status == "offered" {
			offered++
			planned := begin.Add(time.Duration(offered-1) * 25 * time.Millisecond).UnixNano()
			if event.OfferedRound != offered || event.PlannedAtNS != planned {
				t.Fatalf("offered schedule changed: %+v", event)
			}
		}
		if event.Status == "unfinished" && event.Detail == "queue_full" {
			dropped++
		}
	}
	if err := scan.Err(); err != nil || offered != 4 || dropped != 3 {
		t.Fatalf("missing overflow evidence: offered=%d dropped=%d error=%v", offered, dropped, err)
	}
}
