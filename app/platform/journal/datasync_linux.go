package journal

import (
	"os"
	"syscall"
)

// datasync makes the written records durable. fdatasync skips metadata that
// is not needed to read them back (timestamps); a changed size still is.
func datasync(f *os.File) error {
	for {
		err := syscall.Fdatasync(int(f.Fd()))
		if err != syscall.EINTR {
			return err
		}
	}
}
