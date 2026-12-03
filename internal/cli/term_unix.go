//go:build linux || darwin

package cli

import (
	"os"
	"syscall"
	"unsafe"
)

// disableEcho switches off terminal echo and returns a function that puts
// the old settings back. It fails when f is not a terminal. This is the
// small part of golang.org/x/term that hash-password needs, written against
// the standard library so the module stays at its three dependencies.
func disableEcho(f *os.File) (restore func(), err error) {
	fd := f.Fd()
	var old syscall.Termios
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, fd, ioctlGetTermios, uintptr(unsafe.Pointer(&old))); errno != 0 {
		return nil, errno
	}
	quiet := old
	quiet.Lflag &^= syscall.ECHO
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, fd, ioctlSetTermios, uintptr(unsafe.Pointer(&quiet))); errno != 0 {
		return nil, errno
	}
	return func() {
		syscall.Syscall(syscall.SYS_IOCTL, fd, ioctlSetTermios, uintptr(unsafe.Pointer(&old)))
	}, nil
}
