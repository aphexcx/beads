//go:build linux

package main

import (
	"context"
	"os"
	"sync"

	"golang.org/x/sys/unix"
)

// withOutputDisconnectCancel returns a child context that is canceled as soon
// as the reader end of a piped or socket output file disconnects, even before
// export writes its first byte. Regular files, terminals, and devices are
// unaffected. The returned cleanup function stops the watcher goroutine
// synchronously and releases all file descriptors.
func withOutputDisconnectCancel(parent context.Context, out *os.File) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent) //nolint:gosec // G118: cancel is returned and called by caller
	if out == nil {
		return ctx, cancel
	}
	fi, err := out.Stat()
	if err != nil || fi.Mode()&(os.ModeNamedPipe|os.ModeSocket) == 0 {
		return ctx, cancel
	}

	sc, err := out.SyscallConn()
	if err != nil {
		return ctx, cancel
	}
	var (
		dupFD  int
		dupErr error
	)
	if ctrlErr := sc.Control(func(fd uintptr) {
		dupFD, dupErr = unix.FcntlInt(fd, unix.F_DUPFD_CLOEXEC, 0)
	}); ctrlErr != nil || dupErr != nil {
		return ctx, cancel
	}

	wakeR, wakeW, err := os.Pipe()
	if err != nil {
		_ = unix.Close(dupFD)
		return ctx, cancel
	}
	wakeRFD := int(wakeR.Fd())

	var closeWakeOnce sync.Once
	closeWake := func() {
		closeWakeOnce.Do(func() {
			_ = wakeW.Close()
		})
	}
	stopParent := context.AfterFunc(parent, closeWake)

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = wakeR.Close() }()
		defer func() { _ = unix.Close(dupFD) }()

		fds := []unix.PollFd{
			{Fd: int32(dupFD), Events: 0},
			{Fd: int32(wakeRFD), Events: unix.POLLIN},
		}
		for {
			fds[0].Revents = 0
			fds[1].Revents = 0
			_, err := unix.Poll(fds, -1)
			if err == unix.EINTR {
				continue
			}
			if err != nil {
				return
			}
			if fds[1].Revents != 0 {
				return
			}
			if fds[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
				cancel()
				return
			}
		}
	}()

	var cleanupOnce sync.Once
	cleanup := func() {
		cleanupOnce.Do(func() {
			stopParent()
			cancel()
			closeWake()
			<-done
		})
	}
	return ctx, cleanup
}
