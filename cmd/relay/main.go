// Command relay is the webhook relay. All logic lives in internal/cli.
package main

import (
	"os"

	_ "time/tzdata" // times are shown in the zone from TZ, also in an image without zone files

	"relay/internal/cli"
)

func main() {
	os.Exit(cli.Run(cli.Env{
		Args:   os.Args[1:],
		Stdin:  os.Stdin,
		Stdout: os.Stdout,
		Stderr: os.Stderr,
		Getenv: os.Getenv,
	}))
}
