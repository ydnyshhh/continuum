# Working on Continuum

- Use subagents throughout the project. Assign a dedicated implementation owner to each milestone and delegate independent reviews or verification when their scope can stay separate.
- Follow the dependency order and acceptance gates in `docs/architecture/milestones.md`. Verify the prerequisites before beginning dependent implementation.
- Record architecture decisions and compatibility changes in an ADR. Record exact verification commands, environments, results, and unresolved limits in the milestone tracker.
- Keep fixtures synthetic and offline. Obtain explicit approval before paid execution, training, public releases, or deployment.
