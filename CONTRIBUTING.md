# Contributing to rumqttd-next

See [the development guide](AGENTS.md) for workspace layout, required checks,
and testing conventions. Install the local hooks with `pre-commit install`.
See the [release checklist](RELEASE-CHECKLIST.md) for packaging and versioning.

Read the [broker design][design] before changing routing or transport behavior.
Follow the [Code of Conduct][coc] when participating in the project.

## Pull requests

We squash merge pull requests. Use [Conventional Commits][convention] for
the title, with a scope when it helps identify the affected component.

```text
fix(router): release the router thread after the last link closes
```

Explain the change, why it is needed and how you tested it. Include contributor
sign-offs and attribution, and link related issues. Flag breaking changes
and document the upgrade steps in [MIGRATION.md](MIGRATION.md). Follow
semantic versioning and record user-facing changes in the
[broker changelog](rumqttd/CHANGELOG.md).

## License

rumqtt is licensed under the permissive [Apache License Version 2.0][license] and we accept contributions under the implied notion that they are made in complete renunciation of the contributors any rights or claims to the same after the code has been merged into the codebase.

[convention]: https://www.conventionalcommits.org/en/v1.0.0/
[license]: LICENSE
[design]: docs/design.md
[coc]: docs/CoC.md
