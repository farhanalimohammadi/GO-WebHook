package lifecycle

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// RunHealthcheck probes the local AdminServer /healthz endpoint.
// Designed for Distroless containers (which have no shell or curl) via the --healthcheck binary flag.
func RunHealthcheck(ctx context.Context, adminAddr string) error {
	target := normalizeLocalAddr(adminAddr)
	url := fmt.Sprintf("http://%s/healthz", target)

	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return fmt.Errorf("create healthcheck request: %w", err)
	}

	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("probe %s: %w", url, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func normalizeLocalAddr(addr string) string {
	trimmed := strings.TrimSpace(addr)
	if strings.HasPrefix(trimmed, ":") {
		return "127.0.0.1" + trimmed
	}
	if strings.HasPrefix(trimmed, "0.0.0.0:") {
		return "127.0.0.1:" + strings.TrimPrefix(trimmed, "0.0.0.0:")
	}
	return trimmed
}
