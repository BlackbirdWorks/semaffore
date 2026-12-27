# Limits of a targeting rule

The text of a rule is limited in both forms. The work and memory of an evaluation have a budget for JSON Logic only.
The query language has none: its work grows with the number of terms times the size of the context, and nothing but the
limit of the rule text and of the request body bounds it (many `co` terms on one large attribute each scan it).

| limit | query language | JSON Logic |
|---|---|---|
| length | 8 MiB | 1 MiB |
| nesting | 200 levels | 64 levels |
| size | 100 000 tokens, 500 000 list elements | 10 000 nodes, 4 times the length of the text |
| attribute path | 32 names | |
| `segment()` terms | 32 | 32 |
| work of one evaluation | | 100 000 steps |
| values made by one evaluation | | 16 MiB |

A rule over a limit of its text is refused when the flags are loaded, with an error that names the limit. A JSON Logic
rule that reaches a limit while it is evaluated does not match: the flag goes on to its next rule or its default, and the
relay logs an `error` line with the flag set, the flag and the index of the rule ("needs more work or memory than the
limit allows"). At most five such lines are logged each second for the whole relay; `suppressed` on a line is the number
of failures of the second before it that were left out.

A step is one element that an operator reads or makes, or 64 bytes of text. Values of more than 16 MiB asked for at
once are refused before they are built; values made a little at a time run out of steps first.

A rule evaluation that takes 10 000 steps or more, and a JSON Logic rule of 1 000 nodes or more, is costly: the relay
logs a `warn` line `costly rule` with the flag set, the flag, the index of the rule, its `kind` (`jsonlogic` or
`query`), its `steps` and `nodes` (at most one a second).

The 100 000 step limit is for JSON Logic. The query language has no step limit, as in semaphore: each term is evaluated
at most once, so its steps grow with the rule (terms and list elements, both limited at load) times the text of the
context that the comparisons read (limited by the request body limit). A query rule can therefore pass 100 000 steps,
and shows so in `mostSteps`. `GET /info` of the ops port then has `rules`, left out while every rule is cheap
and evaluates:

```json
"rules": {"failures": 3, "overBudget": 1, "mostSteps": 100000, "mostNodes": 1200}
```

`failures` counts the rule evaluations that failed since the relay started, `overBudget` those of them that reached a
limit of work or memory, `mostSteps` and `mostNodes` the most steps that a costly rule took and the most nodes that one has. To find the rule, read the
`error` and `warn` lines, which name it.

