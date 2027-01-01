// Command data_contract records the data contract of the Go SDK as semaphore's own code gives it: the rows of
// crates/semaffore-valkey/tests/valkey_store/data_contract.rs. Run it from this directory: go run . <output directory>
//
// segments.jsonl holds a segment definition and a key prefix with the keys semaphore makes of them and the commands its
// relay sends for a lookup, a snapshot and the metadata. metadata.jsonl holds the fields of a metadata hash and what
// the reader makes of them. usage.jsonl holds counts with the commands that the usage exporter writes them with. The
// first line of each file names the semaphore version the rows came from.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

const semaphorePath = "github.com/blackbirdworks/semaphore"

// instance stands for the random name that an exporter gives itself in the key and the value of its delivery marker.
const instance = "INSTANCE"

type source struct {
	Semaphore string `json:"semaphore"`
}

type segmentRow struct {
	Name       string     `json:"name"`
	Prefix     string     `json:"prefix"`
	Layout     string     `json:"layout"`
	Key        string     `json:"key,omitempty"`
	MissingKey string     `json:"missingKey,omitempty"`
	IDs        []string   `json:"ids"`
	MemberKey  string     `json:"memberKey"`
	MetaKey    string     `json:"metaKey"`
	Lookup     [][]string `json:"lookup"`
	Snapshot   [][]string `json:"snapshot,omitempty"`
	Metadata   [][]string `json:"metadata,omitempty"`
}

type metaRow struct {
	Name   string            `json:"name"`
	Fields map[string]string `json:"fields"`
	Read   string            `json:"read"`
	Meta   *meta             `json:"meta,omitempty"`
	// Format is the number of an unsupported format, absent when it is not a number.
	Format *int `json:"format,omitempty"`
}

type meta struct {
	Version   *int64  `json:"version,omitempty"`
	UpdatedAt *string `json:"updatedAt,omitempty"`
	Members   *int64  `json:"members,omitempty"`
	Pending   bool    `json:"pending"`
}

type record struct {
	Flag     string `json:"flag"`
	Count    int64  `json:"count"`
	LastUsed int64  `json:"lastUsed"`
}

type usageRow struct {
	Name     string     `json:"name"`
	Prefix   string     `json:"prefix"`
	FlagSet  string     `json:"flagSet"`
	Now      int64      `json:"now"`
	Hourly   int64      `json:"hourlySeconds"`
	Daily    int64      `json:"dailySeconds"`
	LastUsed int64      `json:"lastUsedSeconds"`
	Records  []record   `json:"records"`
	Refused  bool       `json:"refused,omitempty"` // the exporter takes no such prefix
	Commands [][]string `json:"commands,omitempty"`
}

// recorder keeps the words of every command that goes through the client.
type recorder struct {
	valkey.Client

	sent [][]string
}

func (r *recorder) keep(commands ...valkey.Completed) {
	for _, command := range commands {
		r.sent = append(r.sent, append([]string(nil), command.Commands()...))
	}
}

func (r *recorder) Do(ctx context.Context, command valkey.Completed) valkey.ValkeyResult {
	r.keep(command)

	return r.Client.Do(ctx, command)
}

func (r *recorder) DoMulti(ctx context.Context, commands ...valkey.Completed) []valkey.ValkeyResult {
	r.keep(commands...)

	return r.Client.DoMulti(ctx, commands...)
}

// Dedicate records what goes over the one connection of a snapshot scan too.
func (r *recorder) Dedicate() (valkey.DedicatedClient, func()) {
	conn, release := r.Client.Dedicate()

	return &dedicated{DedicatedClient: conn, recorder: r}, release
}

// dedicated is a connection of its own that reports to the recorder.
type dedicated struct {
	valkey.DedicatedClient

	recorder *recorder
}

func (d *dedicated) Do(ctx context.Context, command valkey.Completed) valkey.ValkeyResult {
	d.recorder.keep(command)

	return d.DedicatedClient.Do(ctx, command)
}

func (d *dedicated) DoMulti(ctx context.Context, commands ...valkey.Completed) []valkey.ValkeyResult {
	d.recorder.keep(commands...)

	return d.DedicatedClient.DoMulti(ctx, commands...)
}

func (r *recorder) take() [][]string {
	sent := r.sent
	r.sent = nil

	return sent
}

func dial(address string) (*recorder, error) {
	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{address}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
	})
	if err != nil {
		return nil, err
	}

	return &recorder{Client: client}, nil
}

func segments(ctx context.Context, client *recorder) ([]any, error) {
	cases := []segmentRow{
		{Name: "beta", IDs: []string{"ada"}},
		{Name: "beta", IDs: []string{"ada", "grace", "linus"}},
		{Name: "beta", Prefix: "own:prefix:", IDs: []string{"ada"}},
		{Name: "beta", Prefix: "no-colon", IDs: []string{"ada"}},
		{Name: "beta", Key: "hand:made", IDs: []string{"ada"}},
		{Name: "beta", Prefix: "own:prefix:", Key: "hand:{made}", IDs: []string{"ada"}},
		{Name: "beta", MissingKey: "unknown", IDs: []string{"ada", "grace"}},
		{Name: "beta", Layout: "keys", IDs: []string{"ada"}},
		{Name: "beta", Layout: "keys", IDs: []string{"ada", "grace"}},
		{Name: "beta", Layout: "keys", Prefix: "own:prefix:", IDs: []string{"ada"}},
		{Name: "beta", Layout: "keys", Key: "hand:made:", IDs: []string{"ada"}},
		{Name: "a-b_c9", IDs: []string{"ada"}},
		{Name: "beta", IDs: []string{" Ada ", "a b", "a:b", "{ada}", "ключ", "İ"}},
		{Name: "beta", Layout: "keys", IDs: []string{" Ada ", "a b", "a:b", "{ada}", "ключ", "İ"}},
	}

	var rows []any

	for _, row := range cases {
		if row.Layout == "" {
			row.Layout = string(segment.LayoutSet)
		}

		layout := segment.Layout(row.Layout)

		row.MemberKey = row.Key
		if row.MemberKey == "" {
			row.MemberKey = redisproto.DefaultKey(row.Prefix, row.Name, layout)
		}

		row.MetaKey = redisproto.MetaKey(row.Prefix, row.Name)
		snapshot := layout == segment.LayoutSet

		// a minute: the commands are what is recorded, a slow machine must not cut them
		provider, err := valkeysegment.New(client, &valkeysegment.Options{
			KeyPrefix: row.Prefix, Timeout: time.Minute,
			Segments: map[string]valkeysegment.SegmentOptions{row.Name: {
				Layout: layout, Key: row.Key, MissingKey: segment.MissingKey(row.MissingKey),
				Snapshot: snapshot, MetaVersion: snapshot,
			}},
		})
		if err != nil {
			return nil, err
		}

		lookups := make([]segment.Lookup, len(row.IDs))
		for i, id := range row.IDs {
			lookups[i] = segment.Lookup{Segment: row.Name, ID: id}
		}

		// the stub server knows none of these commands and refuses them: only what was sent counts
		client.take()
		_ = provider.Contains(ctx, lookups)
		row.Lookup = client.take()

		if snapshot {
			for range provider.Members(ctx, row.Name) {
			}

			row.Snapshot = client.take()

			_ = provider.RefreshMeta(ctx)
			row.Metadata = client.take()
		}

		provider.Close()

		rows = append(rows, row)
	}

	return rows, nil
}

func metadata() ([]any, error) {
	const at = "2026-12-20T10:00:00Z"

	full := func(changes ...string) map[string]string {
		fields := map[string]string{"version": "3", "updatedAt": at, "members": "2", "layout": "set", "mode": "snapshot"}

		for i := 0; i < len(changes); i += 2 {
			if changes[i+1] == "" {
				delete(fields, changes[i])
			} else {
				fields[changes[i]] = changes[i+1]
			}
		}

		return fields
	}

	cases := []metaRow{
		{Name: "no hash", Fields: map[string]string{}},
		{Name: "valid", Fields: full()},
		{Name: "valid, a lookup keys segment", Fields: full("layout", "keys", "mode", "lookup")},
		{Name: "valid, a change is begun", Fields: full("pending", "change-one")},
		{Name: "only pending", Fields: map[string]string{"pending": "change-one"}},
		{Name: "only an unknown field", Fields: map[string]string{"later": "x"}},
		{Name: "no version", Fields: full("version", "")},
		{Name: "no time", Fields: full("updatedAt", "")},
		{Name: "no layout", Fields: full("layout", "")},
		{Name: "no mode", Fields: full("mode", "")},
		{Name: "no count of members", Fields: full("members", "")},
		{Name: "an epoch", Fields: full("epoch", "one")},
		{Name: "an unknown extra field", Fields: full("later", "x")},
		{Name: "an unknown layout", Fields: full("layout", "tree")},
		{Name: "an unknown mode", Fields: full("mode", "stream")},
		{Name: "a version that is no number", Fields: full("version", "three")},
		{Name: "a version with a fraction", Fields: full("version", "3.5")},
		{Name: "a version with a space", Fields: full("version", " 3")},
		{Name: "a version with a plus sign", Fields: full("version", "+3")},
		{Name: "a version below zero", Fields: full("version", "-3")},
		{Name: "the largest version", Fields: full("version", "9223372036854775807")},
		{Name: "a version over the largest", Fields: full("version", "9223372036854775808")},
		{Name: "a count that is no number", Fields: full("members", "two")},
		{Name: "a time that is no time", Fields: full("updatedAt", "yesterday")},
		{Name: "a time in Unix seconds", Fields: full("updatedAt", "1797760800")},
		{Name: "a time with no zone", Fields: full("updatedAt", "2026-12-20T10:00:00")},
		{Name: "a time with a space", Fields: full("updatedAt", "2026-12-20 10:00:00Z")},
		{Name: "a time with an offset", Fields: full("updatedAt", "2026-12-20T12:00:00+02:00")},
		{Name: "a time with nanoseconds", Fields: full("updatedAt", "2026-12-20T10:00:00.123456789Z")},
		{Name: "a time with milliseconds", Fields: full("updatedAt", "2026-12-20T10:00:00.120Z")},
		{Name: "format 1", Fields: full("format", "1")},
		{Name: "format 2", Fields: full("format", "2")},
		{Name: "format 2 and nothing else", Fields: map[string]string{"format": "2"}},
		{Name: "format 2 with a change begun", Fields: full("format", "2", "pending", "change-one")},
		{Name: "a format with a leading zero", Fields: full("format", "01")},
		{Name: "a format that is no number", Fields: full("format", "two")},
		{Name: "format 0", Fields: full("format", "0")},
		{Name: "format 1 and nothing else", Fields: map[string]string{"format": "1"}},
		{Name: "only the writer", Fields: map[string]string{"writer": "v1.16.0"}},
		{
			Name:   "the settings of the writer",
			Fields: full("format", "1", "normalize", "trimLower", "maxIdBytes", "512", "writer", "v1.15.0"),
		},
	}

	var rows []any

	for _, row := range cases {
		names := redisproto.MetaReadFields()
		values, present := make([]string, len(names)), make([]bool, len(names))

		for i, name := range names {
			values[i], present[i] = row.Fields[name]
		}

		reply, found, err := redisproto.DecodeMetaReply(values, present)

		switch {
		case errors.Is(err, redisproto.ErrBadMeta):
			row.Read = "bad"
		case errors.Is(err, redisproto.ErrUnsupportedFormat):
			row.Read = "unsupported"
			if reply.Meta.Format > 0 {
				row.Format = &reply.Meta.Format
			}
		case err != nil:
			return nil, err
		case !found:
			row.Read = "absent"
		default:
			row.Read = "found"
			row.Meta = &meta{Pending: reply.Pending}

			if !reply.Meta.UpdatedAt.IsZero() {
				stamp := reply.Meta.UpdatedAt.Format(time.RFC3339Nano)
				row.Meta.Version, row.Meta.UpdatedAt = &reply.Meta.Version, &stamp
			}

			if reply.Meta.HasMembers {
				row.Meta.Members = &reply.Meta.Members
			}
		}

		rows = append(rows, row)
	}

	return rows, nil
}

// transactions takes the setup of a connection (the role and the probe) out of the commands of the first flush: what is
// left is the retentions note and the transaction, with the random instance replaced.
func transactions(sent [][]string) [][]string {
	var out [][]string

	for i := 0; i < len(sent); i++ {
		words := sent[i]
		if words[0] == "ROLE" {
			continue
		}

		if words[0] == "MULTI" && i+1 < len(sent) && sent[i+1][0] == "DISCARD" {
			i++

			continue
		}

		if words[0] == "SET" && strings.Contains(words[1], "}:m:") {
			key, id := words[1], words[2]
			random := id[:strings.LastIndexByte(id, '-')]
			words = append([]string(nil), words...)
			words[1], words[2] = strings.Replace(key, random, instance, 1), strings.Replace(id, random, instance, 1)
		}

		out = append(out, words)
	}

	return out
}

func usage(ctx context.Context) ([]any, error) {
	const (
		hour = int64(3600)
		day  = 24 * hour
		// 2026-12-09T09:05:07Z
		now = int64(1796807107)
	)

	standard := func(row usageRow) usageRow {
		row.Now, row.Hourly, row.Daily, row.LastUsed = now, 168*hour, 720*hour, 8760*hour

		return row
	}
	one := []record{{Flag: "alpha", Count: 3, LastUsed: now - 7}}
	cases := []usageRow{
		standard(usageRow{Name: "one flag", FlagSet: "tenant", Records: one}),
		standard(usageRow{Name: "own prefix", Prefix: "own:usage", FlagSet: "tenant", Records: one}),
		standard(usageRow{Name: "prefix with a brace", Prefix: "own{usage", FlagSet: "tenant", Records: one}),
		standard(usageRow{Name: "flag set with an open brace", FlagSet: "a{b", Records: one}),
		standard(usageRow{Name: "flag set with a close brace", FlagSet: "a}b", Records: one}),
		standard(usageRow{Name: "flag set with a colon", FlagSet: "a:b", Records: one}),
		standard(usageRow{Name: "flag set with a percent sign", FlagSet: "a%b", Records: one}),
		standard(usageRow{Name: "flag set with an escape", FlagSet: "a%7Bb", Records: one}),
		standard(usageRow{Name: "flag set with no name", FlagSet: "", Records: one}),
		standard(usageRow{Name: "flag set with a letter outside ASCII", FlagSet: "ключ", Records: one}),
		standard(usageRow{Name: "several flags", FlagSet: "tenant", Records: []record{
			{Flag: "beta", Count: 1, LastUsed: now - 100}, {Flag: "alpha", Count: 2, LastUsed: now - 50},
			{Flag: "a b:{c}", Count: 5, LastUsed: now},
		}}),
		standard(usageRow{Name: "one flag in two hours of a day", FlagSet: "tenant", Records: []record{
			{Flag: "alpha", Count: 2, LastUsed: now - hour}, {Flag: "alpha", Count: 3, LastUsed: now},
		}}),
		standard(usageRow{Name: "one flag in two days", FlagSet: "tenant", Records: []record{
			{Flag: "alpha", Count: 2, LastUsed: now - day}, {Flag: "alpha", Count: 3, LastUsed: now},
		}}),
		standard(usageRow{Name: "the last second of a day", FlagSet: "tenant", Records: []record{
			{Flag: "alpha", Count: 1, LastUsed: 1796774399}, {Flag: "alpha", Count: 1, LastUsed: 1796774400},
		}}),
		{Name: "no hourly buckets", FlagSet: "tenant", Now: now, Daily: 720 * hour, LastUsed: 8760 * hour, Records: one},
		{Name: "no daily buckets", FlagSet: "tenant", Now: now, Hourly: 168 * hour, LastUsed: 8760 * hour, Records: one},
		{Name: "the last use is never pruned", FlagSet: "tenant", Now: now, Hourly: hour, Daily: day, Records: one},
	}

	var rows []any

	for _, row := range cases {
		clock := func() time.Time { return time.Unix(row.Now, 0).UTC() }

		store, err := valkeyfake.New(ctx, clock)
		if err != nil {
			return nil, err
		}

		client, err := dial(store.Addr())
		if err != nil {
			return nil, err
		}

		sink := &valkeyexporter.Exporter{
			Dial: func() (valkey.Client, error) { return client, nil }, Now: clock, KeyPrefix: row.Prefix,
			HourlyRetention: time.Duration(row.Hourly) * time.Second, DailyRetention: time.Duration(row.Daily) * time.Second,
			LastUsedRetention: time.Duration(row.LastUsed) * time.Second, Timeout: time.Minute,
		}

		events := make([]exporter.ExportableEvent, len(row.Records))
		for i, rec := range row.Records {
			used := time.Unix(rec.LastUsed, 0)
			events[i] = exporter.NewUsageEvent(&exporter.UsageEventParams{
				LastUsed: used, WindowStart: used, WindowEnd: used, FlagSet: row.FlagSet, Key: rec.Flag, Count: rec.Count,
			})
		}

		err = sink.Export(ctx, events)

		switch {
		case strings.ContainsAny(row.Prefix, "{}") && err != nil:
			row.Refused = true
		case err != nil:
			return nil, fmt.Errorf("%s: %w", row.Name, err)
		default:
			row.Commands = transactions(client.take())
		}

		client.Close()
		store.Close()

		rows = append(rows, row)
	}

	return rows, nil
}

func version() (string, error) {
	info, ok := debug.ReadBuildInfo()
	if ok {
		for _, dep := range info.Deps {
			// a directory replacement is golden drift with the fetched tree, under a version that names its commit
			if dep.Path == semaphorePath && (dep.Replace == nil || dep.Replace.Version == "(devel)") {
				return dep.Version, nil
			}
		}
	}

	return "", fmt.Errorf("the build does not name the version of %s", semaphorePath)
}

func write(path, semaphore string, rows []any) error {
	var out bytes.Buffer

	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)

	for _, value := range append([]any{source{Semaphore: semaphore}}, rows...) {
		err := enc.Encode(value)
		if err != nil {
			return err
		}
	}

	return os.WriteFile(path, out.Bytes(), 0o644)
}

func run(ctx context.Context, dir string) error {
	semaphore, err := version()
	if err != nil {
		return err
	}

	store, err := valkeyfake.New(ctx, time.Now)
	if err != nil {
		return err
	}
	defer store.Close()

	client, err := dial(store.Addr())
	if err != nil {
		return err
	}
	defer client.Close()

	files := map[string]func() ([]any, error){
		"segments.jsonl": func() ([]any, error) { return segments(ctx, client) },
		"metadata.jsonl": metadata,
		"usage.jsonl":    func() ([]any, error) { return usage(ctx) },
	}

	for name, rows := range files {
		made, err := rows()
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}

		err = write(filepath.Join(dir, name), semaphore, made)
		if err != nil {
			return err
		}
	}

	return nil
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run . <output directory>")
		os.Exit(2)
	}

	err := run(context.Background(), os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
