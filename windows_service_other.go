//go:build !windows

package main

func runEntrypoint() error {
	return runConsole()
}
