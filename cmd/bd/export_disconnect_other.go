//go:build !darwin && !linux

package main

import (
	"context"
	"os"
)

func withOutputDisconnectCancel(parent context.Context, _ *os.File) (context.Context, func()) {
	return context.WithCancel(parent) //nolint:gosec // G118: cancel is returned and called by caller
}
