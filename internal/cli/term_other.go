//go:build !(linux || darwin)

package cli

import (
	"errors"
	"os"
)

func disableEcho(*os.File) (func(), error) {
	return nil, errors.New("disabling echo is unsupported on this platform")
}
