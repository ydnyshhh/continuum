# ADR 0021 · Fixed binary-reward analysis

Status: Accepted

## Context

The original descriptive report preserves local execution receipts. Research estimates also need fixed sample slots, missingness, explicit pairing, root ancestry and independent confirmation. Runtime repeat indices identify deterministic fixture replications. They carry no randomized sampling design.

## Decision

Keep the execution reports and serialized outcome formats compatible. Project their audited raw outcomes into an immutable analysis sample with source, root, state, protocol, treatment and sample namespace identities. Use a separate evidence scope for audited fixture runs, declared samples and the synthetic R0 fixture.

Estimate arm values from valid rewards and report attempted, completed, invalid and absent slots. Use marginal exact binomial intervals for sampled arms. Construct effect intervals by allocating Bonferroni error across two binomial marginals per reported contrast. The paired contrast uses wins minus losses among complete prespecified pairs. Report worst-case bounds over all scheduled slots alongside conditional estimates. The binary confidence construction follows equal-tailed test inversion. [NIST exact binomial confidence limits](https://itl.nist.gov/div898/software/dataplot/refman2/auxillar/exacbici.htm)

Freeze the choice using complete discovery decision arms and a deterministic tie rule. Bind the confirmation design to that receipt, the same causal state and policy, the chosen action and original, a separate randomization namespace and a fixed sample count. Check that the outcome, attempt and rollout identities are disjoint. A positive confirmation requires a complete holdout and a positive lower interval endpoint.

Aggregate complete state contrasts equally within each root, then weight included roots equally. Bootstrap entire root summaries. Withhold the percentile interval for fewer than eight included roots or uniform root effects. Root-cluster intervals describe the supplied population and design assumptions. [Cameron and Miller on clustered inference](https://facultysites.dss.ucdavis.edu/research/Cameron_Miller_JHR_2015_February.pdf)

## Alternatives

Reusing the execution report as an inferential record would leave pairing and confirmation assumptions implicit. Pooling branch samples across roots would overweight roots with more siblings. Computing regret after substituting zero for invalid or absent rewards would confuse system failures with task reward.

Serial analysis takes its parsed inputs and rebuilt report from the verified execution. It rereads the experiment header to detect changes during the audit.

Scheduled analysis likewise projects the already verified campaign and outcome inventory. It rereads the prepared header and committed entries before returning and keeps the existing source identity.

## Consequences

The implementation is dependency-free beyond the existing runtime. Its reward domain is binary and the plan is fixed. Uncertainty for continuous rewards, adaptive stopping, cross-checkpoint multiplicity and population inference needs a separate registered design. A supplied sampling declaration determines the target for inference. Namespace and lineage disjointness check the declared split, while the producer remains responsible for independent random stream generation.

## Validation

Conformance tests cover exact one-trial bounds, complete-pair effects and missing partners, invalid and empty inputs, root equal weighting, duplicate lineage, frozen selection and artifact audit. The R0 fixture independently enumerates rational path values and retains both cohorts' raw observations. See [M8 analysis and fixture evidence](../../research/m8-analysis.md).
