# Checking files before upload

`semaffore check <bootstrap.yaml> [folder]` reads the files with the code the relay reads them with. The folder is laid
out as the bucket or directory of the flag connection. When the file declares several connections that flags can be
read from, one folder cannot stand for all: give `--connection-folder NAME=FOLDER` for each flag connection instead, or the folder is
not read and a `not checked:` line says so. Without a folder only the bootstrap file is checked. No connection is dialled, no secret reference is resolved and nothing is written.

```shell
$ semaffore check bootstrap.yaml ./bucket
error: flags/checkout.yaml: line 1: new-cart.defaultRule: missing default rule (named by flagsets/checkout.yaml)
warning: flags/search.yaml: unknown key ranking.defaultRul is ignored
```

It tells the problems of the flag set files and of the files they name, the flag set files that lose a name, API key
or public flag key to another one (both as `/info` lists them), and, as warnings, the keys that are ignored and the
OpenTelemetry settings that are not supported. A rule that uses a segment nobody defines is a warning, in the words
of the start. A segment definition that its connection cannot serve is a problem (exit code 1), although the start
serves the rest and only warns: the segment would be silently missing.

The start stops at the first fault of a file; `check` goes on. Every flag set file is read, also one that is refused or
loses its name, and so are the files that its sound entries name (an entry with exactly one usable `key` or `prefix`,
on a connection that holds files). Each flag and each segment definition is judged on its own, a repeated key is told
and the rest is still judged, and each broken rule has its key path and, where the file writes it, its line. In the
bootstrap file and in a flag set file a key is named only where it stands directly among settings (a key that no
setting has is named there, so do not write a secret where a setting name belongs) or is a name you choose, such as
that of a connection. Below a setting that takes a value or a list, and below a key that no setting has, no key is
named; neither is an unknown key of `auth` or of a secret reference. The one `client` block that is read further is
that of a Valkey connection: a name there that is no option, or an option that is refused, is named up to its first `:`
and without its value, directly in the block and below `dialer`, `dialer.resolver` and `dialer.keepAliveConfig`; below
any other option no key is named. An `ignored:` line names the keys of a `client` block, as the start does. A
connection or exporter name is shown up to its first `:`. Control characters from a file are shown escaped. The
`SEMAPHORE_*` overrides apply as at a start.

The bootstrap file is judged by the same rules as at a start, with the same words. A file the start refuses is read
field by field: a refused value, an unknown key or a repeated key costs only its own field, so every other field and
list element is still read and judged, with the place it has in the file. Every value that does not decode and every
required field that is missing is told, and beside them every broken rule of what does decode, the rules of the
listeners, connections and usage exporter that only the wiring knows among them, and the warnings. The flag files are
checked with what reads of the file. What could not be checked for a fault elsewhere, and what needs a secret, a store
or a file of the relay's host, is named in a `not checked:` warning. A start can also still fail on a listen address
that cannot be bound or a store that does not answer.

Flags, segment definitions, the entries of a flag set file and the key settings of one are judged in the same way: a
value that does not decode hides no rule of the values beside it. A rule of what is written together (a secret names
one place, `certFile` and `keyFile` go together, a setting is for a dynamic segment) still counts such a value as
written; no rule is told of what the value holds. An entry with a value that does not decode has its files unread, and
a `not checked:` line says so.

Some findings have no line: one about a whole file or place (it cannot be read or listed, is not text, is over a
bound), about something the file does not write, about an admin key that a flag set also has, and a warning. The
warning about a segment that is used and not defined is told for flag sets that are built.

What `check` does not tell until something else is mended:

- At most 20 faults and 20 broken rules of one flag or definition are told, each kind on its own, so that refused
  values never crowd out broken rules; a line says how many more of each there are. A bootstrap file tells 20 refused
  values and counts the rest, and all its broken rules. Of a flag set file 20 faults and 20 broken rules are told, and
  20 repeated keys and 20 unknown keys of a file; a line says when there are more. A file whose aliases multiply to
  more values than are read says that parts of it are not checked.
- A file that the YAML parser cannot read (a syntax error, a second document, a file too deep or too large) has that
  one fault, with a line only when the parser gives one. A flag set file is read for its first document alone, as
  semaphore reads it: what follows that document is not checked.
- A connection or exporter whose `type` or `kind` is missing or does not read: its other settings have no meaning
  without it, and only its name is judged.
- Credentials whose `type` does not read: which keys that type takes is not judged.
- A flag without any variation: the names that its rules use are not judged.
- A fault that needs the parts of the relay (the listeners, their certificates and keys) is not told while another line
  names `server.listeners`, and of an exporter's settings that only the start reads one is told of each group at a time.

A key that is written twice below a value (a member id of a segment, a variation or metadata value) is told with the
path up to that value and its line, never by its name.

| exit code | meaning |
|---|---|
| 0 | nothing is wrong; there may be warnings |
| 1 | at least one problem |
| 2 | wrong arguments |

