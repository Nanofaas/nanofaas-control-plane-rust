# Source-rule v2: close the provider re-export bypass

Root review found an actual limitation after the first gate was accepted:
`lib.rs` could `pub use kubernetes_client::Client`, and a runtime module could
`use crate::Client`. Archunit resolved the consumer to the re-exporting file;
v1 allowed that re-export and returned success. The new real fixture failed
its expected-rejection assertion before the rule change (1 failed test).

The minimal correction permits only module declarations in `lib.rs` for private
providers; provider re-exports are forbidden everywhere outside provider files.
Current product code has no such re-export, so no product API or behavior changes.
This closes the demonstrated path at the re-export, without a custom resolver,
new dependency or transitive graph framework. Macro expansion remains a documented
separate review requirement.

Verification: 15 source-fixture tests pass, all 14 legal Cargo feature profiles
pass, the real repository passes source rules v2, and all-target tool Clippy
passes with warnings denied. The combined local gate is unchanged:
`sh scripts/check_architecture.sh`. The later A1 product validation also reran
this gate. Source diagnostics remain visible (3,969 unknown references after A1),
not silently accepted as complete semantic coverage.
