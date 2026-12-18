# Bind the verified offline canary build

Accepted for offline evidence checking. [Controller decision](0053-audit-the-offline-canary-controller.md) · [Build binding and reproduction](../../research/experiments/live-credit-assignment/deepseek-canary/build-binding.md)

## Context

The frozen amended plan identifies the historical planner and its inputs. The verified offline controller has a separate Git source tree and wheel. Reviewers need a reproducible link between that wheel, the dependency lock, the two registered task configurations and the exact frozen plan and roster.

## Decisions

- Select the retained canonical build report for controller revision `2ffc86800f0f78b47a4294220c44557508fdf902`. Pin its exact bytes, archive-backed source and wheel. The squash merge `6f1bec2e3b72b2505a4860ab20d77821dcedd5cd` has the same source tree. Compare the supplied dependency lock to both the anchored lock digest and the lock embedded in the wheel.
- Verify the wheel by its byte identity before inspecting its bounded members. Bind the controller and task-reader source identities, ordered public alternatives, terminal schemas, instruction and tool declarations, domains and evaluators. Validate the record-lookup fixture against the registered manifest and retain the verified asset hashes. Derive the task evidence with the locked interpreter and readers that match the reviewed wheel.
- Keep the canonical binding outside the frozen plan directories. Verification requires an independently retained binding digest and recomputes the record from the supplied local artifacts. The Git source and build provenance derive from the pinned verification evidence. The verifier reads wheel members without installing or importing the wheel.
- Keep preflight's plan-only report compatible. A successful offline binding check adds offline evidence to the denial report. A live executable review, current provider evidence and authenticated approval remain required. Both runtime transport guards and the frozen planning envelope still apply.
