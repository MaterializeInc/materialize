---
paths: ["src/**/*.rs"]
model: sonnet
effort: low
examples:
  # Moves a watch-channel send into debug_assert!. send takes &self, so clippy
  # is silent.
  send_inside_assert:
    expect: red
    base: 8327b66ed694407f03c272110d36ed3716d42fb3
    finding: src/compute/src/compute_state.rs
  # A call inside debug_assert! that only reads.
  pure_read_in_assert:
    expect: green
    base: 8327b66ed694407f03c272110d36ed3716d42fb3
  # Rewrites dozens of debug_assert! calls into soft assertions and adds none.
  soft_assert_conversion:
    expect: green
    commit: f0cdedca04109ca38ea8fab710bf680e4e00c48b
---

The arguments of `debug_assert!`, `debug_assert_eq!` and `debug_assert_ne!` are
compiled out whenever debug assertions are off, which includes the optimized and
release profiles. An argument must therefore be free of effects that anything
outside the assertion relies on.

## How to check

For every `debug_assert*!` the change adds or modifies, look at each call inside
its arguments and read the callee if its name does not settle the question. It
is a violation when the call changes state or does work that the program needs
to happen: sending on a channel, inserting into or removing from a collection
behind a lock, `RefCell` or atomic, registering or deregistering something,
advancing a cursor that is read again later, writing a file, bumping a metric.

## Not a violation

- Pure reads: getters, `len()`, `is_empty()`, `contains()`, comparisons,
  `matches!`.
- An effect bound to a `let` outside the macro, with the assertion applied to
  the bound value.
- `assert!` and the `soft_assert*!` macros. This check covers the `debug_assert`
  family only.
- A `debug_assert*!` the change only moves or reindents.
