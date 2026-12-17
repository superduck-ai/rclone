//go:build linux

package multimount

import (
	"fmt"

	"golang.org/x/sys/unix"
)

func mountOverlay(lowerDir, upperDir, workDir, target string) error {
	opts := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s,index=off,metacopy=off", lowerDir, upperDir, workDir)
	if err := unix.Mount("overlay", target, "overlay", 0, opts); err != nil {
		return fmt.Errorf("mount overlay on %s (%s): %w", target, opts, err)
	}
	return nil
}

func unmountOverlay(target string) error {
	if err := unix.Unmount(target, 0); err != nil {
		return fmt.Errorf("unmount overlay %s: %w", target, err)
	}
	return nil
}
