# Architecture Decision Records

Each significant design decision gets one file: `NNNN-short-title.md` (for example
`0001-avro-for-cdc-payloads.md`). Open decisions are listed in
[architecture.md § 11](../architecture.md#11-open-decisions).

Records are never edited after they are accepted. To change a decision, write a
new record that supersedes the old one, and set the old one's status to
`Superseded by NNNN`.

## Template

```markdown
# NNNN. Title

- Status: Proposed | Accepted | Superseded by NNNN
- Date: YYYY-MM-DD
- Phase: N

## Context
What problem or question forced a decision? What constraints apply?

## Options considered
1. Option A: pros / cons
2. Option B: pros / cons

## Decision
What was chosen, in one or two sentences.

## Consequences
What becomes easier, what becomes harder, what must be done next.
```
