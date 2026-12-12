//go:build darwin || linux

package main

import (
	"os"
	"runtime"
	"syscall"
)

func peakRSS(state *os.ProcessState) int64 {
	usage, ok := state.SysUsage().(*syscall.Rusage)
	if !ok || usage == nil {
		return 0
	}
	peak := int64(usage.Maxrss)
	if runtime.GOOS == "darwin" {
		peak /= 1024
	}
	return peak
}
