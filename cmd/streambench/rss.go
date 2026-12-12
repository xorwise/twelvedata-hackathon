package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"
)

func rssValue(kib int64) string {
	if kib <= 0 {
		return "n/a"
	}
	return strconv.FormatInt(kib, 10)
}

func currentRSS(ctx context.Context, pid int) int64 {
	switch runtime.GOOS {
	case "linux":
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
		if err == nil {
			return procRSS(string(data))
		}
	case "darwin":
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		command := exec.CommandContext(ctx, "/bin/ps", "-p", strconv.Itoa(pid), "-o", "rss=")
		command.Env = []string{"LC_ALL=C"}
		output, err := command.Output()
		if err == nil {
			kib, err := strconv.ParseInt(strings.TrimSpace(string(output)), 10, 64)
			if err == nil {
				return kib
			}
		}
	}
	return 0
}

func procRSS(data string) int64 {
	for line := range strings.SplitSeq(data, "\n") {
		if value, found := strings.CutPrefix(line, "VmRSS:"); found {
			fields := strings.Fields(value)
			if len(fields) == 2 && fields[1] == "kB" {
				kib, err := strconv.ParseInt(fields[0], 10, 64)
				if err == nil {
					return kib
				}
			}
		}
	}
	return 0
}
