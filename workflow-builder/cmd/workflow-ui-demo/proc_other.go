//go:build !unix

package main

import "os/exec"

// configureProcessGroup is a no-op on non-Unix platforms. Process-group
// based subprocess kill is Linux/Darwin specific; on Windows we accept
// the original exec.CommandContext behavior of killing only the direct
// child.
func configureProcessGroup(cmd *exec.Cmd) {}
