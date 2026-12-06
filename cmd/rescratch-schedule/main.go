package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/sync"
)

const defaultIDs = "config/m1-project-ids.txt"

func main() {
	url := flag.String("sync-url", "http://127.0.0.1:8091", "Sync service URL")
	file := flag.String("ids", defaultIDs, "one project ID per line")
	checksum := flag.String("sha256-file", "", "expected SHA-256 file; the bundled list is checked by default")
	requestID := flag.String("request-id", "", "stable request ID for this submission and its retries")
	flag.Parse()
	if err := schedule(*url, *file, *checksum, *requestID); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func schedule(url, file, checksum, requestID string) error {
	if requestID == "" {
		return errors.New("-request-id is required")
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	if checksum == "" && file == defaultIDs {
		checksum = "config/m1-project-ids.sha256"
	}
	if checksum != "" {
		sum, err := os.ReadFile(checksum)
		if err != nil {
			return err
		}
		fields := strings.Fields(string(sum))
		if len(fields) == 0 || fields[0] != digest {
			return errors.New("project list SHA-256 mismatch")
		}
	}
	ids, err := parseIDs(raw)
	if err != nil {
		return err
	}
	if file == defaultIDs && len(ids) != 1000 {
		return errors.New("the bundled project list must contain 1000 IDs")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	run, err := api.Submit(ctx, &http.Client{Timeout: 30 * time.Second}, url, os.Getenv("RESCRATCH_SCHEDULE_TOKEN"), api.SubmitRequest{
		ClientRequestID: requestID, Source: "fixed-list", ProjectIDs: ids, ConfigSHA256: digest,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(run)
}

func parseIDs(data []byte) ([]int64, error) {
	var ids []int64
	seen := make(map[int64]bool)
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		id, err := strconv.ParseInt(sc.Text(), 10, 64)
		if err != nil || id < 1 || seen[id] {
			return nil, fmt.Errorf("invalid or duplicate project ID at line %d", len(ids)+1)
		}
		seen[id] = true
		ids = append(ids, id)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, errors.New("empty project list")
	}
	return ids, nil
}
