# Startup rejection test: reserve ports through process exit

During independent bootstrap verification, the existing
review_unsupported_capacity_environment_is_rejected test observed a listening
port after the child had exited with the expected invalid-environment error.
Its bind-to-zero helper immediately dropped the listener; a concurrent fixture
could reuse that address. The post-exit TCP probe could not identify which
process owned the port. The seven startup tests passed when run sequentially.

DeepSeek changed only this test: keep both port reservations throughout child
execution and assert the exact configuration diagnostic. A bind error cannot
satisfy that assertion. This tests that invalid configuration is rejected before
listening and removes the unreliable post-exit probe. Production is unchanged.

Independent local verification: seven startup tests passed in parallel, then
the full current core draft passed 1,012 tests with one ignored and zero failed.
Formatting, clippy, source stability, unchanged normal core dependencies and
all 262 SDK file hashes passed. Evidence directories:
.local/m4-bootstrap-root-draft (original failure and focused rechecks) and
.local/m4-bootstrap-root-draft-recheck (full passing run).

The full run includes the unaccepted bootstrap draft. This report accepts only
the test correction; D28 bootstrap validation requires its own final review.
