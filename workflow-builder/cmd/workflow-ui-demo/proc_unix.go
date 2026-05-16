//go:build unix

package main

import (
	"os/exec"
	"syscall"
	"time"
)

// configureProcessGroup makes cmd the leader of its own process group so we
// can signal the entire descendant tree on cancel/timeout. exec.CommandContext
// only kills the direct child by default; flutter spawns dart/pub/gradle/etc
// that would otherwise survive a context kill.
//
// Cancel sends SIGKILL to -pid (negative pid == process group). WaitDelay
// (Go 1.20+) bounds how long Wait blocks after Cancel before forcibly
// closing the I/O pipes — without it a child that ignores SIGKILL on a
// zombie pty could hang Wait indefinitely.
func configureProcessGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	cmd.WaitDelay = 5 * time.Second
}
