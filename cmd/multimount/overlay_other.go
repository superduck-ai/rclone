//go:build !linux

package multimount

import "fmt"

func mountOverlay(_, _, _, target string) error {
	return fmt.Errorf("overlayfs mount on %s is only supported on Linux", target)
}

func unmountOverlay(target string) error {
	return fmt.Errorf("overlayfs unmount on %s is only supported on Linux", target)
}
