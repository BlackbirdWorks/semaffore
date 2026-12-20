// Command golden evaluates a flag file with the semaphore engine and prints JSON lines: the contexts, then the
// evaluations. Usage: go run main.go <flags.yaml> <contexts-out> (the evaluations go to stdout).
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"gopkg.in/yaml.v3"
)

type ctxDef struct {
	ID    int            `json:"id"`
	Key   string         `json:"key"`
	Attrs map[string]any `json:"attrs"`
	Basic bool           `json:"-"` // evaluated by every flag (special contexts)
}

func baseAttrs(n int) map[string]any {
	countries := []string{"FR", "DE", "US", "JP", "BR"}
	plans := []string{"free", "pro", "enterprise"}
	cities := []string{"Paris", "Berlin", "Austin", "Tokyo"}
	roles := []string{"admin", "user", "guest"}
	tagSets := [][]string{{"alpha", "beta"}, {"beta"}, {"gamma", "delta"}, {}}
	tags := make([]any, 0)
	for _, t := range tagSets[n%4] {
		tags = append(tags, t)
	}
	return map[string]any{
		"country":    countries[n%5],
		"age":        n % 80,
		"score":      float64(n%100)/10.0 + 0.5,
		"plan":       plans[n%3],
		"tags":       tags,
		"user":       map[string]any{"address": map[string]any{"city": cities[n%4], "zip": n % 1000}, "role": roles[n%3], "team": fmt.Sprintf("team-%d", n%9)},
		"appVersion": fmt.Sprintf("1.%d.%d", n%10, n%3),
		"signupDate": time.Date(2024, time.Month(1+n%12), 1+n%28, 10, 0, 0, 0, time.UTC).Format(time.RFC3339),
		"beta":       n%2 == 0,
		"tenant":     fmt.Sprintf("tenant-%d", n%7),
	}
}

func buildContexts() (normal, special []ctxDef) {
	for n := 0; n < 2000; n++ {
		normal = append(normal, ctxDef{Key: fmt.Sprintf("user-%d", n), Attrs: baseAttrs(n)})
	}
	add := func(key string, n int, mod func(map[string]any)) {
		a := baseAttrs(n)
		if mod != nil {
			mod(a)
		}
		special = append(special, ctxDef{Key: key, Attrs: a, Basic: true})
	}
	for i, k := range []string{"üser-é", "用户-42", "😀-emoji-key", "naïve ключ"} {
		add(k, 3000+i, nil)
	}
	for i := 0; i < 3; i++ {
		add(strings.Repeat(fmt.Sprintf("long-key-%d-", i), 90), 3100+i, nil)
	}
	add("", 3200, nil)
	add("", 3201, func(a map[string]any) { a["anonymous"] = true })
	add("anon-user", 3202, func(a map[string]any) { a["anonymous"] = true })
	add("known-user", 3203, func(a map[string]any) { a["anonymous"] = false })
	add("no-tenant", 3204, func(a map[string]any) { delete(a, "tenant") })
	add("int-tenant", 3205, func(a map[string]any) { a["tenant"] = 5 })
	add("empty-tenant", 3206, func(a map[string]any) { a["tenant"] = "" })
	add("no-team", 3207, func(a map[string]any) { delete(a, "user") })
	add("", 3208, func(a map[string]any) { delete(a, "tenant") })
	add("legacy-date", 3209, nil)
	add("user-7", 3210, nil) // same key as a normal one, other attributes
	add("sparse", 3211, func(a map[string]any) {
		for _, k := range []string{"country", "age", "score", "plan", "tags", "appVersion", "signupDate", "beta"} {
			delete(a, k)
		}
	})
	return
}

func ts(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func main() {
	flagsPath, ctxOut := os.Args[1], os.Args[2]
	client, err := semaphore.New(&semaphore.Config{LeveledLogger: slog.New(slog.NewTextHandler(os.Stderr, nil)), Retriever: &fileretriever.Retriever{Path: flagsPath}})
	if err != nil {
		panic(err)
	}
	defer client.Close()

	raw, err := os.ReadFile(flagsPath)
	if err != nil {
		panic(err)
	}
	var names map[string]any
	if err := yaml.Unmarshal(raw, &names); err != nil {
		panic(err)
	}
	flags := make([]string, 0, len(names))
	for k := range names {
		flags = append(flags, k)
	}
	sort.Strings(flags)

	normal, special := buildContexts()
	all := append(append([]ctxDef{}, normal...), special...)
	for i := range all {
		all[i].ID = i
	}
	cf, _ := os.Create(ctxOut)
	cw := bufio.NewWriter(cf)
	for _, c := range all {
		b, _ := json.Marshal(c)
		cw.Write(b)
		cw.WriteString("\n")
	}
	cw.Flush()
	cf.Close()

	std := []string{"2025-03-20T12:00:00Z"}
	sched := []string{"2025-03-01T00:00:00Z", "2025-03-10T00:00:00Z", "2025-03-15T12:00:00Z", "2025-03-20T00:00:00Z", "2025-03-24T00:00:00Z", "2025-03-25T00:00:00Z", "2025-03-29T00:00:00Z", "2025-03-31T00:00:00Z"}
	prog := []string{"2025-02-28T00:00:00Z", "2025-03-01T00:00:00Z", "2025-03-03T06:00:00Z", "2025-03-06T00:00:00Z", "2025-03-10T12:00:00Z", "2025-03-11T00:00:00Z", "2025-03-20T00:00:00Z"}
	exp := []string{"2025-02-15T00:00:00Z", "2025-03-01T00:00:00Z", "2025-03-15T00:00:00Z", "2025-04-01T00:00:00Z", "2025-04-02T00:00:00Z"}
	type spec struct {
		wide     bool
		instants []string
	}
	specs := map[string]spec{
		"split-50-50": {true, std}, "split-10-20-70": {true, std}, "split-fractional": {true, std},
		"split-sum-below-100": {true, std}, "split-sum-above-100": {true, std}, "rule-query-percentage": {true, std},
		"bucketing-key": {true, std}, "bucketing-key-nested": {true, std},
		"progressive-rule": {false, prog}, "progressive-partial": {false, prog},
		"experiment-window": {false, exp}, "experiment-start-only": {false, []string{"2025-03-14T00:00:00Z", "2025-03-15T00:00:00Z", "2025-03-16T00:00:00Z"}},
		"scheduled-default": {false, sched}, "scheduled-rules": {false, sched}, "scheduled-split": {false, sched},
		"scheduled-disable": {false, sched}, "scheduled-experiment": {false, sched}, "scheduled-unordered": {false, sched},
		"scheduled-progressive": {false, sched},
		"query-dates":           {false, []string{"2025-03-10T00:00:00Z", "2025-03-15T00:00:00Z", "2025-03-20T00:00:00Z"}},
	}

	out := bufio.NewWriter(os.Stdout)
	defer out.Flush()
	count := 0
	for _, flag := range flags {
		sp, ok := specs[flag]
		if !ok {
			sp = spec{false, std}
		}
		var ctxs []ctxDef
		if sp.wide {
			ctxs = append(ctxs, all...)
		} else {
			ctxs = append(ctxs, all[:100]...)
			ctxs = append(ctxs, all[len(normal):]...)
		}
		for _, c := range ctxs {
			for _, at := range sp.instants {
				b := ffcontext.NewEvaluationContextBuilder(c.Key)
				for k, v := range c.Attrs {
					b.AddCustom(k, v)
				}
				b.AddCustom("semaphore", map[string]any{"currentDateTime": ts(at).Format(time.RFC3339Nano)})
				res, err := client.RawVariation(flag, b.Build(), nil)
				line := map[string]any{
					"flag": flag, "ctx": c.ID, "time": at,
					"variation": res.VariationType, "value": res.Value, "reason": string(res.Reason),
					"cacheable": res.Cacheable, "trackEvents": res.TrackEvents,
				}
				if res.ErrorCode != "" {
					line["errorCode"] = string(res.ErrorCode)
				}
				if res.Version != "" {
					line["version"] = res.Version
				}
				if len(res.Metadata) > 0 {
					line["metadata"] = res.Metadata
				}
				if err != nil {
					line["err"] = err.Error()
				}
				enc, merr := json.Marshal(line)
				if merr != nil {
					panic(merr)
				}
				out.Write(enc)
				out.WriteString("\n")
				count++
			}
		}
	}
	fmt.Fprintln(os.Stderr, "lines:", count)
}
