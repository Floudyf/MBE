//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package management

import (
	"os"
	"syscall"
)

func lockJournal(file *os.File) error {
	return syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}
