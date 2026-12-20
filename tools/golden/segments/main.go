// Command segments evaluates the segment flags with semaphore's engine and an in-memory segment provider, and prints
// one JSON line per (flag, context). Usage: go run main.go <flags.yaml> <members.json> <contexts-out>; evaluations go
// to stdout. Flags named seg-* run against a healthy store, down-* against a store that fails every dynamic lookup.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"gopkg.in/yaml.v3"
)

var errDown = errors.New("segment store down")

type provider struct {
	segment.NoCapabilities
	mem  *segment.MemoryProvider
	down bool
}

func (p provider) Contains(ctx context.Context, lookups []segment.Lookup) error {
	if p.down {
		return errDown
	}
	return p.mem.Contains(ctx, lookups)
}

type ctxDef struct {
	ID    int            `json:"id"`
	Key   string         `json:"key"`
	Attrs map[string]any `json:"attrs"`
}

func contexts() []ctxDef {
	var out []ctxDef
	uids := []map[string]any{{}, {"uid": "alice"}, {"uid": "bob"}, {"uid": 42}, {"uid": 7.0}, {"uid": 7.5}, {"uid": true}, {"uid": ""}, {"uid": "carol"}}
	for _, key := range []string{"alice", "bob", "carol", "dave", "mallory", ""} {
		for _, u := range uids {
			for _, plan := range []string{"pro", "free"} {
				a := map[string]any{"plan": plan}
				for k, v := range u {
					a[k] = v
				}
				out = append(out, ctxDef{ID: len(out), Key: key, Attrs: a})
			}
		}
	}
	return out
}

func definitions() []segment.Definition {
	dyn := func(name string, onErr segment.OnError, missing segment.MissingKey) segment.Definition {
		return segment.Definition{Name: name, Dynamic: true, Mode: segment.ModeLookup, OnError: onErr, MissingKey: missing}
	}
	return []segment.Definition{
		dyn("beta-users", "", ""), dyn("churned", "", ""),
		{Name: "vip"},
		dyn("gone", "", ""), // absent in the store, default missingKey: not a member
		dyn("gone-unk", segment.OnErrorUnknown, segment.MissingUnknown),
		dyn("gone-mem", segment.OnErrorMember, segment.MissingUnknown),
		dyn("err-member", segment.OnErrorMember, ""), dyn("err-unknown", segment.OnErrorUnknown, ""),
	}
}

func main() {
	flagsPath, membersPath, ctxOut := os.Args[1], os.Args[2], os.Args[3]
	rawMembers, err := os.ReadFile(membersPath)
	if err != nil {
		panic(err)
	}
	members := map[string][]string{}
	if err := json.Unmarshal(rawMembers, &members); err != nil {
		panic(err)
	}
	catalog, err := segment.NewCatalog(definitions()...)
	if err != nil {
		panic(err)
	}
	mem := segment.NewMemoryProvider(members).WithMissing(segment.MissingUnknown)
	mk := func(down bool) *semaphore.Client {
		c, err := semaphore.New(&semaphore.Config{
			LeveledLogger: slog.New(slog.NewTextHandler(os.Stderr, nil)), Retriever: &fileretriever.Retriever{Path: flagsPath},
			Segments: catalog, SegmentProvider: provider{mem: mem, down: down},
		})
		if err != nil {
			panic(err)
		}
		return c
	}
	healthy, down := mk(false), mk(true)
	defer healthy.Close()
	defer down.Close()

	raw, _ := os.ReadFile(flagsPath)
	var names map[string]any
	if err := yaml.Unmarshal(raw, &names); err != nil {
		panic(err)
	}
	flags := make([]string, 0, len(names))
	for k := range names {
		flags = append(flags, k)
	}
	sort.Strings(flags)

	all := contexts()
	cf, _ := os.Create(ctxOut)
	cw := bufio.NewWriter(cf)
	for _, c := range all {
		b, _ := json.Marshal(c)
		cw.Write(b)
		cw.WriteString("\n")
	}
	cw.Flush()
	cf.Close()

	out := bufio.NewWriter(os.Stdout)
	defer out.Flush()
	for _, flag := range flags {
		client := healthy
		if strings.HasPrefix(flag, "down-") {
			client = down
		}
		for _, c := range all {
			b := ffcontext.NewEvaluationContextBuilder(c.Key)
			for k, v := range c.Attrs {
				b.AddCustom(k, v)
			}
			res, err := client.RawVariation(flag, b.Build(), nil)
			line := map[string]any{
				"flag": flag, "ctx": c.ID, "variation": res.VariationType, "value": res.Value, "reason": string(res.Reason),
				"cacheable": res.Cacheable, "trackEvents": res.TrackEvents, "segmentStatus": res.SegmentStatus.String(),
			}
			if res.ErrorCode != "" {
				line["errorCode"] = string(res.ErrorCode)
			}
			if rn, ok := res.Metadata["evaluatedRuleName"]; ok {
				line["ruleName"] = rn
			}
			if err != nil {
				line["err"] = err.Error()
			}
			enc, merr := json.Marshal(line)
			if merr != nil {
				panic(fmt.Sprint(merr))
			}
			out.Write(enc)
			out.WriteString("\n")
		}
	}
}
