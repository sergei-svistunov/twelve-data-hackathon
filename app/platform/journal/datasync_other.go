//go:build !linux

package journal

import "os"

// datasync makes the written records durable.
func datasync(f *os.File) error { return f.Sync() }
