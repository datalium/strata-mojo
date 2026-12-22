## What this changes

<!-- What the change does and why. Link the issue it fixes, e.g. "Fixes #123". -->

## Checklist

- [ ] **Tests:** every behaviour it adds or changes has a test, and `pixi run test` and `pixi run format` pass (see [CONTRIBUTING.md](CONTRIBUTING.md)).
- [ ] **Strata's rules:** what it reads and writes follows `schema/`, and a port keeps Rust's order of checks and the text of its messages.
- [ ] **API:** a new public name is re-exported from `strata/__init__.mojo`; a name only the engine uses starts with `_`.
- [ ] **CHANGELOG:** an entry under the next version, if users would notice the change.
- [ ] **Signed off:** every commit has a `Signed-off-by` line (`git commit -s`, see the DCO in CONTRIBUTING.md).
