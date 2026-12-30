// Command http serves flag sets from a built Go relay of semaphore, sends raw request bytes and records what it
// answers, into crates/semaffore/tests/fixtures: if_none_match.jsonl (conditional and date headers), unauthorized.jsonl
// (the headers of every 401) and auth_states.jsonl (which request is served for which flag set states).
//
//	go run ./http <go-relay-binary> <work-dir> <recorded-auth-states.jsonl> <out-dir> [port]
//
// The state, key and route of each row of auth_states.jsonl are read from the recorded file.
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"semaffore.invalid/golden/live/pyjson"
	"semaffore.invalid/golden/live/relay"
)

type recorder struct {
	relay string
	work  string
	port  int
}

func writeRows[T any](path string, rows []T) error {
	var out []byte

	for _, row := range rows {
		line, err := pyjson.Marshal(row)
		if err != nil {
			return err
		}

		out = append(append(out, line...), '\n')
	}

	return os.WriteFile(path, out, 0o644)
}

func run(ctx context.Context, r recorder, recorded, out string) error {
	conditional, err := r.conditional(ctx)
	if err != nil {
		return fmt.Errorf("conditional headers: %w", err)
	}

	err = writeRows(filepath.Join(out, "if_none_match.jsonl"), conditional)
	if err != nil {
		return err
	}

	refused, err := r.unauthorized(ctx)
	if err != nil {
		return fmt.Errorf("401 answers: %w", err)
	}

	err = writeRows(filepath.Join(out, "unauthorized.jsonl"), refused)
	if err != nil {
		return err
	}

	states, err := r.authStates(ctx, recorded)
	if err != nil {
		return fmt.Errorf("flag set states: %w", err)
	}

	return writeRows(filepath.Join(out, "auth_states.jsonl"), states)
}

func port(ctx context.Context, args []string) (int, error) {
	if len(args) > 5 {
		return strconv.Atoi(args[5])
	}

	return relay.FreePort(ctx)
}

func main() {
	if len(os.Args) < 5 || len(os.Args) > 6 {
		fmt.Fprintln(os.Stderr,
			"usage: go run ./http <go-relay-binary> <work-dir> <recorded-auth-states.jsonl> <out-dir> [port]")
		os.Exit(2)
	}

	ctx := context.Background()

	listen, err := port(ctx, os.Args)
	if err == nil {
		err = run(ctx, recorder{relay: os.Args[1], work: os.Args[2], port: listen}, os.Args[3], os.Args[4])
	}

	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
