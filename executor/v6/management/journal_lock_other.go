//go:build !windows && !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly

package management

import (
	"errors"
	"os"
)

func lockJournal(*os.File) error {
	return errors.New("management journal locking is unsupported on this platform")
}
