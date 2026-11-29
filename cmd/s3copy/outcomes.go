package main

import (
	"context"
	"sync/atomic"
)

type countsKey struct{}
type copyCounts struct{ transferred, skipped, failed atomic.Int64 }

func (c *copyCounts) print() {
	label := "copied"
	if dryRun {
		label = "planned"
	}
	logInfo("%s=%d skipped=%d failed=%d\n", label, c.transferred.Load(), c.skipped.Load(), c.failed.Load())
}

func recordOutcome(ctx context.Context, skipped bool, err error) {
	c, _ := ctx.Value(countsKey{}).(*copyCounts)
	if c == nil {
		return
	}
	switch {
	case err != nil:
		c.failed.Add(1)
	case skipped:
		c.skipped.Add(1)
	default:
		c.transferred.Add(1)
	}
}

func previewPrefixes(src, dst string) {
	if dryRun {
		logInfo("Preview source: %s\nPreview destination: %s\n", src, dst)
	}
}
