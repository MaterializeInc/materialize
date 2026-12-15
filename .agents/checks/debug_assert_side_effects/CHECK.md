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
  # The same send inside soft_assert_no_log!, which skips its arguments while
  # soft assertions are off.
  send_inside_soft_assert:
    expect: red
    base: 8327b66ed694407f03c272110d36ed3716d42fb3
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
release profiles. The `soft_assert*_no_log!` macros skip theirs at runtime while
soft assertions are off, the default in such a build. An argument of either
family must therefore be free of effects that anything outside the assertion
relies on.

## How to check

For every `debug_assert*!` and `soft_assert*_no_log!` the change adds or
modifies, look at each call inside its arguments and read the callee if its name
does not settle the question. It is a violation when the call changes state or
does work that the program needs to happen: sending on a channel, inserting into
or removing from a collection, through `&mut` or behind a lock, `RefCell` or
atomic, registering or deregistering something, advancing a cursor that is read
again later, writing a file, bumping a metric.

## Not a violation

- Pure reads: getters, `len()`, `is_empty()`, `contains()`, comparisons,
  `matches!`.
- An effect that is only a cost of computing the asserted value, such as paging
  data in, filling a cache, or the metrics that count that work. Nothing outside
  the assertion relies on it.
- An effect bound to a `let` outside the macro, with the assertion applied to
  the bound value.
- `assert!` and the `soft_assert*_or_log!` macros, which evaluate their
  condition in every build.
- An assertion the change only moves or reindents.
