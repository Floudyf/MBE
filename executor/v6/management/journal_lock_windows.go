package management

import (
	"os"
	"syscall"
	"unsafe"
)

var lockFileEx = syscall.NewLazyDLL("kernel32.dll").NewProc("LockFileEx")

func lockJournal(file *os.File) error {
	const exclusiveAndFailImmediately = 3
	// Lock one byte beyond the journal payload. Locking the file handle
	// prevents duplicate writers, and the OS releases it on process exit.
	lock := syscall.Overlapped{OffsetHigh: 1}
	ok, _, err := lockFileEx.Call(file.Fd(), exclusiveAndFailImmediately, 0, 1, 0, uintptr(unsafe.Pointer(&lock)))
	if ok == 0 {
		return err
	}
	return nil
}
