// Command bootstrap_refresh records literals.json.b64 and bootstrap_rows.jsonl.b64 again from a checkout of semaphore,
// which is only read: the work runs in a throw-away copy of its HEAD.
//
//	go run ./bootstrap_refresh <semaphore-repository> <semaffore-repository>
//
// The literal documents are every document that semaphore's bootstrap tests pass to Parse; tools/golden/bootstrap
// (run inside the copy) asks semaphore what it says of them and of the mutations of the base document.
package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"

	"semaffore.invalid/golden/live/refresh"
)

const loader = "internal/relay/bootstrap"

type paths struct {
	semaphore string
	recorder  string
	golden    string
	work      string
}

// command runs name in dir with the workspace of Go off.
func command(ctx context.Context, dir string, out io.Writer, env []string, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, out, os.Stderr
	cmd.Env = append(append(os.Environ(), "GOWORK=off"), env...)

	err := cmd.Run()
	if err != nil {
		return fmt.Errorf("%s %v: %w", name, args, err)
	}

	return nil
}

// copyTree unpacks HEAD of semaphore into the work directory.
func (p paths) copyTree(ctx context.Context) error {
	archive := filepath.Join(p.work, "semaphore.tar")

	err := command(ctx, p.semaphore, os.Stdout, nil, "git", "archive", "-o", archive, "HEAD")
	if err != nil {
		return err
	}

	err = command(ctx, p.work, os.Stdout, nil, "tar", "-x", "-f", archive)
	if err != nil {
		return err
	}

	return os.Remove(archive)
}

// capture runs semaphore's bootstrap tests with the hook in Parse and returns the documents they parsed.
func (p paths) capture(ctx context.Context) ([]refresh.Document, error) {
	load := filepath.Join(p.work, loader, "load.go")

	source, err := os.ReadFile(load)
	if err != nil {
		return nil, err
	}

	hooked, err := refresh.AddHook(source)
	if err != nil {
		return nil, err
	}

	err = errors.Join(
		os.WriteFile(load, hooked, 0o600),
		os.WriteFile(filepath.Join(p.work, loader, "capture_hook.go"), refresh.Hook, 0o600),
	)
	if err != nil {
		return nil, err
	}

	captured := filepath.Join(p.work, "captured.jsonl")

	// a failing test would leave a partial capture: stop, publish nothing
	err = command(ctx, p.work, io.Discard, []string{"SEMAFFORE_CAPTURE=" + captured},
		"go", "test", "-count=1", "./"+loader+"/...")
	if err != nil {
		return nil, err
	}

	lines, err := os.ReadFile(captured)
	if err != nil {
		return nil, err
	}

	return refresh.Documents(lines)
}

// rows asks semaphore what it says of the documents and of the mutations of the base document.
func (p paths) rows(ctx context.Context, name string, documents []refresh.Document) (literals, rows []byte, err error) {
	literals, err = refresh.Layout(documents)
	if err != nil {
		return nil, nil, err
	}

	file := filepath.Join(p.work, name+".json")

	err = os.WriteFile(file, literals, 0o600)
	if err != nil {
		return nil, nil, err
	}

	out, err := os.Create(filepath.Join(p.work, name+".jsonl"))
	if err != nil {
		return nil, nil, err
	}

	err = command(ctx, p.work, out, nil, "go", "run", "./"+loader+"/diffgen",
		filepath.Join(p.golden, "bootstrap_base.json"), file, filepath.Join(p.recorder, "extra_rows.json"))

	err = errors.Join(err, out.Close())
	if err != nil {
		return nil, nil, err
	}

	rows, err = os.ReadFile(out.Name())

	return literals, rows, err
}

func (p paths) addGenerator() error {
	source, err := os.ReadFile(filepath.Join(p.recorder, "main.go"))
	if err != nil {
		return err
	}

	dir := filepath.Join(p.work, loader, "diffgen")

	err = os.Mkdir(dir, 0o750)
	if err != nil {
		return err
	}

	return os.WriteFile(filepath.Join(dir, "main.go"), source, 0o600)
}

// publish replaces the checked-in files, only after every step ended well.
func (p paths) publish(literals, rows []byte) error {
	if len(literals) == 0 || len(rows) == 0 {
		return errors.New("nothing was recorded")
	}

	err := errors.Join(
		os.WriteFile(filepath.Join(p.recorder, "literals.json.b64"), refresh.Wrapped(literals), 0o644),
		os.WriteFile(filepath.Join(p.golden, "bootstrap_rows.jsonl.b64"), refresh.Wrapped(rows), 0o644),
	)
	if err != nil {
		return err
	}

	fmt.Println("put the new SHA-256 values into crates/semaffore-config/tests/bootstrap/bootstrap_golden.rs:")
	fmt.Printf("%x  bootstrap_rows.jsonl\n%x  literals.json\n", sha256.Sum256(rows), sha256.Sum256(literals))

	return nil
}

func (p paths) record(ctx context.Context) error {
	err := p.copyTree(ctx)
	if err != nil {
		return err
	}

	original, err := p.capture(ctx)
	if err != nil {
		return err
	}

	err = p.addGenerator()
	if err != nil {
		return err
	}

	// the substitution runs BEFORE both sides do; the captured documents only show that the answers did not change
	neutral, changed := refresh.Neutral(original)
	fmt.Printf("documents with a value substituted: %d of %d\n", changed, len(neutral))

	literals, rows, err := p.rows(ctx, "literals", neutral)
	if err != nil {
		return err
	}

	_, before, err := p.rows(ctx, "orig", original)
	if err != nil {
		return err
	}

	compared, err := refresh.SameAnswers(rows, before)
	if err != nil {
		return err
	}

	fmt.Printf("literal rows compared: %d, answers changed by the substitution: 0\n", compared)

	return p.publish(literals, rows)
}

func run(ctx context.Context, semaphore, semaffore string) (err error) {
	root, err := filepath.Abs(semaffore)
	if err != nil {
		return err
	}

	work, err := os.MkdirTemp("", "bootstrap-refresh-")
	if err != nil {
		return err
	}

	defer func() { err = errors.Join(err, os.RemoveAll(work)) }()

	return paths{
		semaphore: semaphore,
		recorder:  filepath.Join(root, "tools/golden/bootstrap"),
		golden:    filepath.Join(root, "crates/semaffore-config/tests/fixtures/golden"),
		work:      work,
	}.record(ctx)
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: go run ./bootstrap_refresh <semaphore-repository> <semaffore-repository>")
		os.Exit(2)
	}

	err := run(context.Background(), os.Args[1], os.Args[2])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
