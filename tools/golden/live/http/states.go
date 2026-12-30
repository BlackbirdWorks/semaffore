package main

import "fmt"

const (
	good  = "good.yaml"
	other = "good2.yaml"
	bad   = "bad.yaml"
)

// flagSet is a flag set file. keys nil says public with no apiKeys, empty says public with an empty list.
func flagSet(name, file string, keys *string) string {
	var line string

	switch {
	case keys == nil:
		line = "public: true\n"
	case *keys == "":
		line = "public: true\napiKeys: []\n"
	default:
		line = "apiKeys: [" + *keys + "]\n"
	}

	return "name: " + name + "\n" + line + "flags:\n  - key: " + file + "\n"
}

// stateFiles are the files of a flag set state of crates/semaffore/tests/relay/key_auth.rs.
func stateFiles(keys secrets, state string) (map[string]string, error) {
	contents := map[string]string{
		good:  flags,
		other: "g:\n  variations:\n    a: 2\n  defaultRule:\n    variation: a\n",
		bad:   "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: zz\n",
	}
	empty, k1, k2 := "", &keys.k1, &keys.k2
	twice, withEmpty, outside := keys.k1+", "+keys.k1, keys.k1+`, ""`, &keys.utf8

	type set struct {
		keys         *string
		at, file, as string
	}

	s := func(file string, keys *string) set { return set{keys: keys, at: "s", file: file, as: "s"} }
	t := func(file string, keys *string) set { return set{keys: keys, at: "t", file: file, as: "t"} }

	states := map[string]struct {
		sets  []set
		files []string
	}{
		"none":                     {files: []string{good}},
		"refused-k1":               {sets: []set{s(bad, k1)}, files: []string{bad}},
		"refused-k1+served-k2":     {sets: []set{s(bad, k1), t(good, k2)}, files: []string{bad, good}},
		"refused-nokeys":           {sets: []set{s(bad, nil)}, files: []string{bad}},
		"served-k2+refused-nokeys": {sets: []set{s(bad, nil), t(good, k2)}, files: []string{bad, good}},
		"public+refused-k1":        {sets: []set{s(bad, k1), t(good, nil)}, files: []string{bad, good}},
		"badname-k1":               {sets: []set{{keys: k1, at: "s", file: good, as: "Bad_Name"}}, files: []string{good}},
		"emptykeys":                {sets: []set{s(good, &empty)}, files: []string{good}},
		"dup-key":                  {sets: []set{s(good, &twice)}, files: []string{good}},
		"empty-key":                {sets: []set{s(good, &withEmpty)}, files: []string{good}},
		"two-sets":                 {sets: []set{s(good, k1), t(other, k2)}, files: []string{good, other}},
		"public-only":              {sets: []set{t(other, nil)}, files: []string{other}},
		"utf8-key":                 {sets: []set{s(good, outside)}, files: []string{good}},
		"two-sets-public":          {sets: []set{s(good, k1), t(other, nil)}, files: []string{good, other}},
	}

	found, ok := states[state]
	if !ok {
		return nil, fmt.Errorf("no flag set state %q", state)
	}

	out := map[string]string{}

	for _, one := range found.sets {
		out["flagsets/"+one.at+".yaml"] = flagSet(one.as, one.file, one.keys)
	}

	for _, name := range found.files {
		out[name] = contents[name]
	}

	return out, nil
}
