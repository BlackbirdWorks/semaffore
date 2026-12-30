package main

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"semaffore.invalid/golden/live/relay"
)

const (
	bulk   = "/ofrep/v1/evaluate/flags"
	single = "/ofrep/v1/evaluate/flags/f"
	body   = `{"context":{"targetingKey":"u"}}`
)

var errNoAnswer = errors.New("not an HTTP answer")

// header is one header line; its value is bytes, which need not be text.
type header struct{ name, value string }

type reply struct {
	headers []header // lower-cased names, in order; values read as Latin-1
	body    []byte
	status  int
}

func (r reply) has(name string) (string, bool) {
	i := slices.IndexFunc(r.headers, func(h header) bool { return h.name == name })
	if i < 0 {
		return "", false
	}

	return r.headers[i].value, true
}

// exchange writes one request byte for byte: some header bytes are refused by client libraries.
func (r recorder) exchange(ctx context.Context, method, path string, headers []header) (out reply, err error) {
	var request bytes.Buffer

	fmt.Fprintf(&request, "%s %s HTTP/1.1\r\nHost: relay\r\nConnection: close\r\n", method, path)

	for _, one := range headers {
		request.WriteString(one.name + ": " + one.value + "\r\n")
	}

	fmt.Fprintf(&request, "Content-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body)

	dialer := net.Dialer{Timeout: 10 * time.Second}

	conn, err := dialer.DialContext(ctx, "tcp", "127.0.0.1:"+strconv.Itoa(r.port))
	if err != nil {
		return reply{}, fmt.Errorf("reach the relay: %w", err)
	}

	defer func() { err = errors.Join(err, conn.Close()) }()

	err = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if err != nil {
		return reply{}, err
	}

	_, err = conn.Write(request.Bytes())
	if err != nil {
		return reply{}, fmt.Errorf("send a request: %w", err)
	}

	data, err := io.ReadAll(conn)
	if err != nil {
		return reply{}, fmt.Errorf("read an answer: %w", err)
	}

	return parse(data)
}

func latin1(text []byte) string {
	out := make([]rune, len(text))
	for i, b := range text {
		out[i] = rune(b)
	}

	return string(out)
}

// parse keeps the headers as they are on the wire, which net/http would not.
func parse(data []byte) (reply, error) {
	top, rest, _ := bytes.Cut(data, []byte("\r\n\r\n"))
	lines := strings.Split(latin1(top), "\r\n")

	first := strings.Fields(lines[0])
	if len(first) < 2 {
		return reply{}, errNoAnswer
	}

	status, err := strconv.Atoi(first[1])
	if err != nil {
		return reply{}, errNoAnswer
	}

	out := reply{status: status, body: rest}

	for _, line := range lines[1:] {
		name, value, found := strings.Cut(line, ":")
		if !found {
			return reply{}, errNoAnswer
		}

		out.headers = append(out.headers, header{strings.ToLower(name), strings.TrimSpace(value)})
	}

	slices.SortFunc(out.headers, func(a, b header) int {
		return cmp.Or(cmp.Compare(a.name, b.name), cmp.Compare(a.value, b.value))
	})

	return out, nil
}

// serving runs do while a relay serves files, written under the directory of state.
func (r recorder) serving(ctx context.Context, state string, files map[string]string, do func() error) (err error) {
	root := filepath.Join(r.work, state)

	err = errors.Join(os.RemoveAll(root), os.MkdirAll(filepath.Join(root, "flagsets"), 0o750))
	if err != nil {
		return err
	}

	for path, content := range files {
		err = os.WriteFile(filepath.Join(root, path), []byte(content), 0o600)
		if err != nil {
			return err
		}
	}

	err = os.WriteFile(root+".bootstrap.yaml", []byte(relay.Bootstrap(root, r.port)), 0o600)
	if err != nil {
		return err
	}

	cmd := exec.CommandContext(ctx, r.relay)
	cmd.Env = append(os.Environ(), "SEMAPHORE_CONFIG="+root+".bootstrap.yaml")

	// one log for each start, not all starts of a state
	err = os.RemoveAll(root + ".log")
	if err != nil {
		return err
	}

	process, err := relay.Start(cmd, root+".log")
	if err != nil {
		return err
	}

	defer func() { err = errors.Join(err, process.Stop(30*time.Second)) }()

	for range 100 {
		time.Sleep(200 * time.Millisecond)

		ready, err := r.exchange(ctx, "GET", "/readyz", nil)
		if err == nil && ready.status == 200 {
			break
		}
	}

	time.Sleep(500 * time.Millisecond)

	return do()
}
