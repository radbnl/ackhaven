package cli

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

// readPassword asks for the password without echo, twice, when stdin is a
// terminal. When stdin is a pipe it reads one line.
func readPassword(stdin io.Reader, prompt io.Writer) ([]byte, error) {
	return readPasswordInput(stdin, prompt, false)
}

// readPasswordInput requires a terminal with echo disabled for account recovery.
// hash-password also accepts a single line from a pipe for automated setup.
func readPasswordInput(stdin io.Reader, prompt io.Writer, terminalRequired bool) ([]byte, error) {
	reader := bufio.NewReader(stdin)
	file, isFile := stdin.(*os.File)
	var restore func()
	if isFile {
		restore, _ = disableEcho(file)
	}
	if restore == nil {
		if terminalRequired {
			return nil, errors.New("password recovery requires an interactive terminal")
		}
		return readLine(reader)
	}
	defer restore()

	// Give the terminal its echo back when the user aborts with Ctrl-C.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	defer func() { signal.Stop(sig); close(done) }()
	go func() {
		select {
		case <-sig:
			restore()
			fmt.Fprintln(prompt)
			os.Exit(130)
		case <-done:
		}
	}()

	fmt.Fprint(prompt, "Password: ")
	first, err := readLine(reader)
	fmt.Fprintln(prompt)
	if err != nil {
		return nil, err
	}
	fmt.Fprint(prompt, "Confirm password: ")
	second, err := readLine(reader)
	fmt.Fprintln(prompt)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(first, second) {
		return nil, errors.New("passwords do not match")
	}
	return first, nil
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil && !(errors.Is(err, io.EOF) && len(line) > 0) {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("no password supplied")
		}
		return nil, err
	}
	return bytes.TrimRight(line, "\r\n"), nil
}
