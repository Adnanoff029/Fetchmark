//go:build !linux && !darwin && !windows

package fsstate

import "os"

func AvailableBytes(*os.File) (uint64, bool) { return 0, false }
