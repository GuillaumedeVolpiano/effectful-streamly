# Revision history for effectful-streamly

## 0.1.0.2 -- 2026-11-27

* Documentation corrected against that of streamly: `parBuffered` uses one
  thread and keeps the stream serial; the function given to `fromCallback`
  must itself pass the callback to another thread; `parConcatIterate` is
  described as the traversal of a tree only.
* No change of interface. The dependency bounds are stated once in the
  cabal file, and the imports list the names they use.
* The examples of the documentation import the names they use; each was
  typechecked.

## 0.1.0.1 -- 2026-11-27

* Builds with GHC 9.8 and 9.10 as well as 9.12: the language is GHC2021
  with the extensions GHC2024 adds, and the bounds on `base` and on the
  libraries that come with the compiler are wider.
* Every exported name is documented.

## 0.1.0.0 -- 2026-11-21

* `Effectful.Streamly`: `concurrently` and `concurrentlyWith`, which make a
  concurrent stream work in `Eff` whatever the unlifting strategy of its
  consumer.
* `Effectful.Streamly.Stream`: `Streamly.Data.Stream.Prelude` for `Eff`,
  with every concurrent combinator wrapped. Deprecated combinators are left
  out.
