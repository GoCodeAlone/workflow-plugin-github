// verify-go-test-receipt checks that selected tests actually completed, rather
// than trusting a green package or matching human-readable test output.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
)

type event struct {
	Package string
	Test    string
	Action  string
}

type observation struct {
	ran, passed bool
}

func verifyReceipt(input io.Reader, pkg string, required []string) error {
	if pkg == "" || len(required) == 0 {
		return fmt.Errorf("package and required test names must be specified")
	}
	wanted := make(map[string]bool, len(required))
	for _, name := range required {
		if name == "" || wanted[name] {
			return fmt.Errorf("empty or duplicate required test %q", name)
		}
		wanted[name] = true
	}
	matches := func(name string) bool {
		for root := range wanted {
			if name == root || strings.HasPrefix(name, root+"/") {
				return true
			}
		}
		return false
	}
	observed := map[string]observation{}
	started, passed := false, false
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		var e event
		if err := json.Unmarshal(scanner.Bytes(), &e); err != nil || e.Action == "" {
			return fmt.Errorf("invalid Go test JSON event")
		}
		if e.Package != pkg {
			continue
		}
		if e.Test == "" {
			switch e.Action {
			case "start":
				if started || passed {
					return fmt.Errorf("duplicate package start: %s", pkg)
				}
				started = true
			case "pass":
				if !started || passed {
					return fmt.Errorf("ambiguous package pass: %s", pkg)
				}
				for _, name := range required {
					if !observed[name].passed {
						return fmt.Errorf("required test did not pass: %s", name)
					}
				}
				for name, state := range observed {
					if !state.passed {
						return fmt.Errorf("required test subtree did not finish: %s", name)
					}
				}
				passed = true
			case "skip", "fail":
				return fmt.Errorf("required package %s: %s", e.Action, pkg)
			}
			continue
		}
		if !matches(e.Test) {
			continue // unrelated opt-in tests may legitimately skip
		}
		state := observed[e.Test]
		switch e.Action {
		case "run":
			if !started || passed || state.ran || state.passed {
				return fmt.Errorf("ambiguous test run: %s", e.Test)
			}
			state.ran = true
		case "pass":
			if !started || passed || !state.ran || state.passed {
				return fmt.Errorf("ambiguous test pass: %s", e.Test)
			}
			state.passed = true
		case "skip", "fail":
			return fmt.Errorf("required test %s: %s", e.Action, e.Test)
		default:
			continue // output, pause, and cont are not completion evidence
		}
		observed[e.Test] = state
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read Go test receipt: %w", err)
	}
	if !started || !passed {
		return fmt.Errorf("required package did not pass: %s", pkg)
	}
	return nil
}

func main() {
	if len(os.Args) < 4 {
		fmt.Fprintln(os.Stderr, "usage: verify-go-test-receipt FILE PACKAGE TEST [TEST ...]")
		os.Exit(2)
	}
	receipt, err := os.Open(os.Args[1])
	if err == nil {
		defer receipt.Close()
		err = verifyReceipt(receipt, os.Args[2], os.Args[3:])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("required tests passed exactly once without skip: %s (%d names)\n", os.Args[2], len(os.Args)-3)
}
