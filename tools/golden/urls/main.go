// Command urls records what semaphore says of a URL as server.ofrepEventStream.baseUrl and as an entry of
// server.streams.allowedOrigins: the rows of crates/semaffore-config/tests/url_golden.rs. It asks semaphore's own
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
	baseURLPath   = "server.ofrepEventStream.baseUrl"
	originsPath   = "server.streams.allowedOrigins"
)

type source struct {
	Semaphore string `json:"semaphore"`
}

type row struct {
	URL     *string `json:"url,omitempty"`
	B64     string  `json:"b64,omitempty"`
	BaseURL string  `json:"baseUrl"`
	Origin  string  `json:"origin"`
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

	// schemes and what comes before the authority
	for _, scheme := range []string{"", "http", "https", "HTTP", "hTtPs", "ftp", "ws", "file", "htt", "httpss", "1http", " http"} {
		for _, sep := range []string{"://", ":", ":/", ":///", "//", ""} {
			add(scheme+sep+"h", scheme+sep+"h:80/p")
		}
	}

	// authorities: user info, host and port in every combination
	hosts := []string{
		"", "h", "example.com", "my_minio", "a..b", "-", ".", "*", "1.2.3.4", "999.1.1.1", "é.example", "日本",
		"[::1]", "[::]", "[fd00::1]", "[::ffff:1.2.3.4]", "[1:2:3:4:5:6:7:8]", "[1.2.3.4]", "[x]", "[v1.a]", "[]",
		"[::1", "::1]", "::1", "[[::1]]", "[::1]x", "a[::1]", "[fe80::1%25eth0]", "[fe80::1%eth0]", "[fe80::1%25]",
		"[fe80::1%25en%200]", "[%3A%3A1]", "{host}", "${HOST}", "ex%20ample.com", "h%25", "h%C3%A9", "h%41", "h%zz",
		"h%", "h%2", "a|b", `a\b`, "a b", "a<b>", `a"b`, "a^b", "a`b",
	}
	for _, user := range []string{"", "@", "u@", "u:p@", "u%40@", "a@b@", "é@", "u v@", "[@", "%zz@"} {
		for _, host := range hosts {
			add("http://" + user + host)
		}
	}

	for _, host := range hosts {
		for _, port := range []string{":", ":80", ":0", ":99999999999999999999", ":-1", ":+1", ":x", ":8 0", "::", ":80:80"} {
			add("https://" + host + port)
		}

		add("http://"+host+"/", "http://"+host+"/p", "http://"+host+"?q", "http://"+host+"#f")
	}

	// what follows the authority
	for _, tail := range []string{
		"/", "//", "/a/b/", "/a b", "/é", "/%", "/%2", "/%zz", "/%41", "/%00", "/a:b", "/a@b", "/[x]", "/{x}", "/|",
		`/\`, "/^", "/`", `/"`, "/<>", "?", "?a=b", "?%zz", "??", "?#", "#", "#f", "#%zz", "#%41", "#a#b", "#a b",
		"#é", "#[", "/p?q#f", ":80/p", ":x/p",
	} {
		add("http://h"+tail, "https://[::1]"+tail)
	}

	// every ASCII byte, and one above it, in each place
	chars := []string{"é", "\u00a0", "\u2028"}
	for b := range 128 {
		chars = append(chars, string(rune(b)))
	}

	for _, c := range chars {
		add(
			"http://a"+c+"b",
			"http://h:8"+c,
			"http://u"+c+"v@h",
			"http://[::1%25a"+c+"]",
			"http://[::1"+c+"]",
			"http://[::1]"+c,
			"http://h/a"+c+"b",
			"http://h/?a"+c,
			"http://h/#a"+c,
			"ht"+c+"p://h",
		)
	}

	// every escape of a byte, where Go reads escapes differently
	for b := range 256 {
		escape := fmt.Sprintf("%%%02X", b)
		add("http://a"+escape, "http://[::1%25a"+escape+"]", "http://h/"+strings.ToLower(escape))
	}

	// endpoints of real deployments, and the forms this relay came to refuse
	add(
		"http://localhost:9000", "http://minio.default.svc.cluster.local:9000/", "http://my_minio:9000",
		"http://[::1]:4566", "http://[fd00::1]:9000/path", "http://[fe80::1%25eth0]:9000",
		"HTTPS://Flags.Example.com", "https://flags.example.com/", "https://flags.example.com/base/path",
		"https://s3.eu-west-1.amazonaws.com", "https://sts.amazonaws.com", "https://user:pw@s3.example.com",
		"localhost:9000", " http://localhost:9000", "http://localhost:9000 ", "http://::1:9000",
		"http://[fe80::1%eth0]:9000", "http://{host}:9000", "http://${HOST}:9000", "http://ex%20ample.com",
		"http://a|b:9000", `http://a\b:9000`, "https://:80", "https://app.example.com:8443",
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
	if out.BaseURL, err = reason(baseURLPath, "ofrepEventStream: {baseUrl: "+quoted+"}"); err != nil {
		return row{}, err
	}

	out.Origin, err = reason(originsPath, "streams: {allowedOrigins: ["+quoted+"]}")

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
