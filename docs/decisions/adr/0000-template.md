# ADR-NNNN: <decision title>

Copy this file to `NNNN-kebab-title.md` with the next free number.

**Is it an ADR?** Write an ADR only if the decision does at least one of these:

- shapes a component
- shapes a boundary between components
- shapes a guarantee one pod relies on from another

**and** reversing it would change more than one pod's code.

Anything smaller is one row in the [decision log](../log.md).

## Status

Draft
<!-- One of: Draft | Accepted · partner YYYY-MM-DD[, YYYY-MM-DD] | Superseded by ADR-NNNN.
     A partner date must have a matching docs/meetings/YYYY-MM-DD-*.md note. -->

Deciders: <names> · Date: YYYY-MM-DD

## Context

Which requirement forces this decision? Link `../../requirements.md` and the observed
facts in `../../emulator-behaviour.md`.

## Options

At least two realistic options, each with the reason it won or lost.

## Decision

What was chosen, stated precisely enough that a pod can build against it.

## Consequences

What became easier, what became harder or riskier, and what stays open.

## Evidence

The prototype, test or measurement behind the decision. Link rows in
`../../benchmarks.md#tests` by id (T01 …).

## Revisit when

The measured result or event that would reopen this decision.
