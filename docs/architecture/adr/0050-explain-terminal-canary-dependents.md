# Explain terminal canary dependents

## Context

The offline review reproduced a 12-slot campaign on `0adb3fc` where three sources and their six continuations succeeded. An invalid fourth source left its two dependents queued forever. The subsequent recovery patch closed those slots in the terminal source transaction and added restart backfill. The journal held their result digest, while readers had to join the source attempt and reason themselves. Cancelling a legacy campaign before recovery could also hide an already-determined missing-source cause.

The README's allocation command used the default profile, which omitted the successful alternative described in its prose.

## Decisions

- Expose missing-source dispositions through the existing canary audit. Read the frozen sample and source identities, exact terminal source attempt, status, reason, result digest and disposition event sequence. Derive the projection from the verified journal and roster without changing stored records.
- Reconcile existing terminal-source failures before cancelling the remaining queue. Recovery and cancellation use the same transaction boundary and require no provider admissions for dependent slots. Uncertain source reservations retain their existing monetary state and policy hold.
- Use the shipped allocation TOML in the README. The offline install verifier runs the literal documented commands from a fresh source distribution with a locked no-dev environment. It checks report equality and both successful alternative repeats alongside the installed-wheel quickstart.

## Compatibility and limits

The change preserves the campaign schema, historical event identities, frozen roster and authority, and default SDK allocation profile. Explicit recovery remains the mutating restart path. The test using injected uncertain source exposure establishes ledger behavior only.

[Canary cut binding](0047-bind-canary-cuts-inside-campaign.md) · [Local campaign recovery](../local-campaigns.md)
