//go:build !darwin

package fsstate

import "os"

func SyncFile(file *os.File) error { return file.Sync() }
