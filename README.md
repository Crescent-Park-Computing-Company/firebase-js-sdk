# Firebase Database transaction cancellation release

`@firebase/database@1.1.3-cache-seeding.93`, built from merged source commit `44b0f42da222742fa2def9097dfed9f8b24d70ab` (Firebase SDK PR #23). The source tree matches reviewed PR head `1b11cc16824b2e45b435d72de8769b9137003688`.

Overlapping writes that cancel the same transaction now retain it until the server response completes cleanup. No cache format change.

Build: set the database package version above, run `npm run build`, then `npm pack` at this built-package commit.
