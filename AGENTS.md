# Communication style

- Follow ASD-STE100

# Issue triage

- To set, check, or explain the Priority of an issue, follow [`.claude/skills/issue-priority/SKILL.md`](.claude/skills/issue-priority/SKILL.md). It is the single source of truth for the priority rules.
- To classify an issue (its impacts, its area, and its native classes), follow [`.claude/skills/issue-classification/SKILL.md`](.claude/skills/issue-classification/SKILL.md).
- A vulnerability that is not public yet goes into a private security report (**Security** → **Report a vulnerability**), never into an issue or a pull request. The classification skill defines such a vulnerability, and the priority skill says how to handle the public issue.

# Pull requests

## Tests

- When you fix a bug in the communication with ClickHouse, first try to reproduce it with a real ClickHouse server. Put the test in `tests/it/`. Run it against the server from `docker-compose.yml` (see `CONTRIBUTING.md`).
- Use queries and settings to make the server cause the bug. For example, `throwIf()` gives an error at a known row, and `sleepEachRow()` with `max_execution_time` gives a timeout. See `tests/it/cursor_error.rs`.
- A mock server does only what you tell it to do. It does not show how ClickHouse operates. Thus a test with a mock server can pass while the bug is still there.
- Use a mock server only if you cannot reproduce the bug with a real server after a reasonable effort. Tell why in a comment in the test code.
- If you use a mock server, use `clickhouse::test::Mock` (feature `test-util`, see `tests/it/mock.rs`). Write your own mock server only if `clickhouse::test::Mock` cannot do what the test needs. Consider extending `clickhouse::test::Mock` before writing your own mock server.
- A bug in the compile-time checks of `#[derive(Row)]` does not need a server. Add a compile-fail test to `tests/ui/` (see `tests/ui.rs`).

## CHANGELOG

- **Do not** edit `CHANGELOG.md` or `ext-arrow/CHANGELOG.md`. Parallel pull requests that edit these files conflict.
- Write the CHANGELOG entry in the pull request description.
- Write one short sentence if possible. Tell what changes for the user.
- Put the entry under a section name that `CHANGELOG.md` uses: `Added`, `Changed`, `Deprecated`, `Removed` or `Fixed`.
- End the entry with a link to the pull request, not to the issue. If you do not know the pull request number yet, open the pull request first, then update the description.
- If the change is in `ext-arrow/`, say that the entry is for `ext-arrow/CHANGELOG.md`.
- If the change has no effect on users (for example tests, CI or refactoring), write "No CHANGELOG entry".

Example:

~~~md
### Fixed

* Fixed handling of JSON type hints starting with `SKIP`. ([#485])

[#485]: https://github.com/ClickHouse/clickhouse-rs/pull/485
~~~

# Upstream SQL test harness

- For work in `tests/clickhouse-test-runner/`, read [`tests/clickhouse-test-runner/AGENTS.md`](tests/clickhouse-test-runner/AGENTS.md).
