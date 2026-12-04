# AGENTS.md

## Style

When writing Rust code, ensure you're following the [Style Guide](./STYLE_GUIDE.MD).

### Line Endings

Do not use `CRLF` line endings for any file. Only use normalized `LF` endings.

### Markdown

When generating Markdown (documentation or plans), always follow the [rumdl rules](./.rumdl.toml)
and run `rumdl check <markdownfile>`, fixing any errors displayed.

## Testing

Code should not be added without accompanying unit tests, unless they prove impractical or impossible to write.

## Documentation

For any code or configuration changes in the repo, ensure the [docs](./docs/) reflect and do not contradict
the new changes. If available, use the `nvidia-tech-docs` skills library to audit the changes to ensure docs
conform to NVIDIA public-facing documentation requirements.

## Preparing a pull request

Draft the description locally using the [PR template](.github/pull_request_template.md).
Review the full diff from the merge base with the target branch. For a local draft, include any
uncommitted changes intended for the PR. Count added and deleted lines outside test code.
Aim for 300 or fewer. At 500 or more, split the PR or obtain a size exception from the maintainer
responsible for the affected component. Use [CODEOWNERS](.github/CODEOWNERS) to find the team to ask
who can grant the exception. If you cannot confirm who can grant it, split the PR.

- **Pull Request:** Explain the problem, what changes for users or callers, and any compatibility impact.
- **Testing:** List the tests run and their results. For a bug fix, identify the regression test and say
  whether you verified that it fails before the fix and passes afterward. Report required CI status for
  the current PR head and identify validation that is pending, unavailable, or was not run.
- **QA And Release Notes:** Describe any deployment impact and what QA should verify.
- **Additional Notes:** Give the changed non-test line count. If a size exception was requested, say
  whether it is pending or granted. Point reviewers to any code or design decision that needs attention.
  For each correctness issue raised during AI review, identify the fix or explain why the author disagrees.

Follow the target repository's approval rules. For contributions, see
[CONTRIBUTING.md](CONTRIBUTING.md#pull-request-guidelines).

## Pre-flight Checks

Before you're considered done with a set of changes, always run the following commands and rectify any linting/formatting
errors or failing tests before presenting the changes to the user for review.

### Build

```bash
just build
```

### Formatting/Linting

```bash
just check
just docs-api
```

### Cargo Tests

```bash
just test
cargo test --test grpc_e2e
just test-full
```

NOTE: Some e2e tests require non-loopback IP addresses to pass. Run the e2e tests outside the sandbox environment.
