<!--
  Draft PR template for lobster — fills the "no template" gap surfaced
  by the repo audit. Target location: .github/pull_request_template.md

  Four sections: phase, summary, blocking points, links. The labeler + gates
  already encode the rest.
-->

## Phase

<!-- Pick ONE. Delete the other two rows. -->
- [ ] 💬 **Design** — spec under `polaris/design/` or Typst exploration
- [ ] 🚢 **Declare** — CUE-only edits under `polaris/**` or `config/**`
- [ ] 📽️ **Develop** — code change against frozen Design + Declare contract

## Summary

<!-- 1–3 bullets. Focus on the "why" and the observable outcome. -->

## Blocking points / Limits

<!--
  REQUIRED for Phase 1 (Design). Force yourself to state what this design
  cannot do, where it will likely break, and what follow-up work is deferred.
  Reviewers use this to bound the diff in the Declare and Develop PRs.

  - Known limitations of the approach (what it won't solve)
  - Open technical risks (what might not work in practice)
  - Explicit deferrals (what's left for a later phase / PR)

  For Phase 2/3, short bullets on any constraint discovered during Declare
  or Develop that the Design did not anticipate.
-->

## References

- Jira: https://ledgerhq.atlassian.net/browse/BACK-XXXXX
<!-- For Phase 2/3, also link the upstream PR(s): -->
- Design PR: #
- Declare PR: #

## Test plan

<!-- Only required for Phase 3 (Develop). Delete otherwise. -->
- [ ] `sbt scalafmtAll Test/compile scalafmtAll`
- [ ] `mise run vet`
- [ ] …
