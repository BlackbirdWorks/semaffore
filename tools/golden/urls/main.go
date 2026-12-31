// Command urls records what semaphore says of a URL as server.streams.sse.publicUrl and as an entry of
// server.streams.allowedOrigins: the rows of crates/semaffore-config/tests/connection/url_golden.rs. It asks semaphore's own
// bootstrap reader, so it runs on the net/url of the toolchain that go.mod names, which must be the one the Go relay
// is built with. Run it from this directory: go run . <output directory>
//
// The first line of urls.jsonl names the semaphore version the rows came from. An empty verdict means accepted. A URL
// with an @ is written as base64, so that no scanner reads it as a credential.
package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const (
	semaphorePath = "github.com/blackbirdworks/semaphore"
	publicURLPath = "server.streams.sse.publicUrl"
	originsPath   = "server.streams.allowedOrigins"
)

// URLs with a password, as base64 so that the code holds no literal credential.
const (
	userPart       = "dTpwQA=="                                 // a user part
	wholeURL       = "aHR0cHM6Ly91c2VyOnB3QHMzLmV4YW1wbGUuY29t" // a whole URL
	afterBackslash = "aHR0cDovL2FcdTpwQGg="                     // a password after a backslash
)

// decoded gives the text of one of the constants above.
func decoded(b64 string) string {
	text, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		panic(err)
	}

	return string(text)
}

type source struct {
	Semaphore string `json:"semaphore"`
}

type row struct {
	URL       *string `json:"url,omitempty"`
	B64       string  `json:"b64,omitempty"`
	PublicURL string  `json:"publicUrl"`
	Origin    string  `json:"origin"`
}

// urls gives the URLs to judge, each once, in a fixed order.
func urls() []string {
	var out []string

	seen := map[string]bool{}
	add := func(all ...string) {
		for _, u := range all {
			if !seen[u] {
				seen[u] = true
				out = append(out, u)
			}
		}
	}

	// what comes before the authority
	for _, scheme := range []string{"", "http", "HTTPS", "ftp", "file"} {
		for _, sep := range []string{"://", ":", ":/", ":///", "//"} {
			add(scheme + sep + "h")
		}
	}

	add(" http://h", "http://h ", "ht\ttp://h", "http://h\n", "1http://h")

	// hosts
	for _, host := range []string{
		"", "h", "example.com", "my_minio", "a..b", "1.2.3.4", "999.1.1.1", "é.example", "[::1]", "[fd00::1]",
		"[::ffff:1.2.3.4]", "[1.2.3.4]", "[x]", "[v1.a]", "[]", "[::1", "::1]", "::1", "[::1]x", "a[::1]",
		"[fe80::1%25eth0]", "[fe80::1%eth0]", "[fe80::1%25]", "[fe80::1%25en%200]", "[%3A%3A1]", "{host}", "${HOST}",
		"ex%20ample.com", "h%25", "h%C3%A9", "h%41", "h%zz", "h%", "a|b", `a\b`, "a b", "a<b>", `a"b`, "a^b", "a`b",
		"a\u00a0b", "a\x00b",
	} {
		add("http://" + host)
	}

	// user parts
	for _, user := range []string{"@", "u@", decoded(userPart), "é@", "u v@"} {
		for _, host := range []string{"h", "999.1.1.1", ""} {
			add("http://" + user + host)
		}
	}

	// ports
	for _, host := range []string{"", "h", "[::1]"} {
		for _, port := range []string{":", ":80", ":65535", ":65536", ":-1", ":x", "::", ":80:80"} {
			add("https://" + host + port)
		}
	}

	// what follows the authority
	for _, tail := range []string{
		"/", "//", "/a/b/", "/.", "/%2e", "/a b", "/é", "/%", "/%zz", "/%00", "/a@b", "/{x}", `/\`, "?", "?a=b",
		"?%zz", "#", "#f", "#%zz", "/p?q#f",
	} {
		add("http://h" + tail)
	}

	// endpoints of real deployments, and the forms this relay came to refuse
	add(
		"http://minio.1", "http://minio.1:9000", "http://localhost:9000", "http://minio.default.svc.cluster.local:9000/", "http://my_minio:9000",
		"http://[::1]:4566", "http://[::1]:9000/", "http://[fd00::1]:9000/path", "http://[fe80::1%25eth0]:9000",
		"HTTPS://Flags.Example.com", "https://flags.example.com/", "https://flags.example.com/base/path",
		"https://s3.eu-west-1.amazonaws.com", "https://s3.eu-west-1.amazonaws.com:443", "http://minio:80",
		"https://sts.amazonaws.com", decoded(wholeURL),
		"localhost:9000", " http://localhost:9000", "http://localhost:9000 ", "http://::1:9000",
		"http://[fe80::1%eth0]:9000", "http://{host}:9000", "http://${HOST}:9000", "http://ex%20ample.com",
		"http://a|b:9000", `http://a\b:9000`, "https://:80", "https://app.example.com:8443",
		decoded(afterBackslash),
	)

	return out
}

// reason is what the reader says of the setting at path in the file with that server line; empty when it accepts it.
func reason(path, server string) (string, error) {
	file := "version: 2\nconnections:\n  c: {type: file, path: flags}\nflagSets:\n  sources:\n" +
		"    - {connection: c, prefix: flagsets/}\nserver:\n  " + server + "\n"

	_, err := bootstrap.Parse([]byte(file), nil, bootstrap.LoadOptions{})
	if err == nil {
		return "", nil
	}

	all := []error{err}

	var joined interface{ Unwrap() []error }
	if errors.As(err, &joined) {
		all = joined.Unwrap()
	}

	var found *bootstrap.Error
	if len(all) != 1 || !errors.As(all[0], &found) || found.Path != path || found.Detail == "" {
		return "", fmt.Errorf("an error that is not one refusal of %s: %w", path, err)
	}

	return found.Detail, nil
}

func record(u string) (row, error) {
	out := row{URL: &u}
	if strings.Contains(u, "@") {
		out = row{B64: base64.StdEncoding.EncodeToString([]byte(u))}
	}

	// the escapes of QuoteToASCII are escapes of a double-quoted YAML scalar
	quoted := strconv.QuoteToASCII(u)

	var err error
	if out.PublicURL, err = reason(publicURLPath, "streams: {sse: {enabled: true, publicUrl: "+quoted+"}}"); err != nil {
		return row{}, err
	}

	out.Origin, err = reason(originsPath, "streams: {websocket: {enabled: true}, allowedOrigins: ["+quoted+"]}")

	return out, err
}

func version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}

	for _, dep := range info.Deps {
		if dep.Path == semaphorePath {
			return dep.Version
		}
	}

	return ""
}

func run(dir string) error {
	var buf bytes.Buffer

	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)

	if err := encoder.Encode(source{Semaphore: version()}); err != nil {
		return err
	}

	for _, u := range urls() {
		out, err := record(u)
		if err != nil {
			return fmt.Errorf("%q: %w", u, err)
		}

		if err := encoder.Encode(out); err != nil {
			return err
		}
	}

	return os.WriteFile(filepath.Join(dir, "urls.jsonl"), buf.Bytes(), 0o600)
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run . <output directory>")
		os.Exit(2)
	}

	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
