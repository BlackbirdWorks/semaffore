// Command scenario_copy copies the shared scenario files of semaphore into provider_tests/ (package scenarios).
//
//	go run ./scenario_copy <semaphore-checkout> <semaffore-repository>
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"semaffore.invalid/golden/live/scenarios"
)

const suites = "openfeature/provider_tests"

var errDirty = errors.New("the source files are not those of commit")

func git(ctx context.Context, repository string, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "git", append([]string{"-C", repository}, args...)...).Output()
	if err != nil {
		return "", fmt.Errorf("git %v: %w", args, err)
	}

	return strings.TrimSpace(string(out)), nil
}

func run(ctx context.Context, semaphore, semaffore string) error {
	commit, err := git(ctx, semaphore, "rev-parse", "HEAD")
	if err != nil {
		return err
	}

	changed, err := git(ctx, semaphore, "status", "--porcelain", "--", suites)
	if err != nil {
		return err
	}

	if changed != "" {
		return fmt.Errorf("%w %s", errDirty, commit)
	}

	return scenarios.Copy(filepath.Join(semaphore, suites), filepath.Join(semaffore, "provider_tests"), commit)
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: go run ./scenario_copy <semaphore-checkout> <semaffore-repository>")
		os.Exit(2)
	}

	err := run(context.Background(), os.Args[1], os.Args[2])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
