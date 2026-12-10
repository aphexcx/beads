//go:build darwin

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

	kq, err := unix.Kqueue()
	if err != nil {
		_ = unix.Close(dupFD)
		return ctx, cancel
	}
	unix.CloseOnExec(kq)

	wakeR, wakeW, err := os.Pipe()
	if err != nil {
		_ = unix.Close(kq)
		_ = unix.Close(dupFD)
		return ctx, cancel
	}
	wakeRFD := int(wakeR.Fd())

	changes := []unix.Kevent_t{
		{
			Ident:  uint64(dupFD),
			Filter: unix.EVFILT_WRITE,
			Flags:  unix.EV_ADD | unix.EV_CLEAR,
		},
		{
			Ident:  uint64(wakeRFD),
			Filter: unix.EVFILT_READ,
			Flags:  unix.EV_ADD,
		},
	}
	if _, err := unix.Kevent(kq, changes, nil, nil); err != nil {
		_ = wakeR.Close()
		_ = wakeW.Close()
		_ = unix.Close(kq)
		_ = unix.Close(dupFD)
		return ctx, cancel
	}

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
		defer func() { _ = unix.Close(kq) }()
		defer func() { _ = unix.Close(dupFD) }()

		var events [4]unix.Kevent_t
		for {
			n, err := unix.Kevent(kq, nil, events[:], nil)
			if err == unix.EINTR {
				continue
			}
			if err != nil {
				return
			}
			for i := 0; i < n; i++ {
				ev := events[i]
				if ev.Ident == uint64(wakeRFD) {
					return
				}
				if ev.Ident == uint64(dupFD) && (ev.Flags&unix.EV_EOF != 0 || ev.Flags&unix.EV_ERROR != 0) {
					cancel()
					return
				}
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
