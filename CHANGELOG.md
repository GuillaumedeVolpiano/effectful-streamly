# Revision history for effectful-streamly

## 0.1.0.0 -- 2026-11-28

* First release on Hackage.
* `Effectful.Streamly`: `concurrently` and `concurrentlyWith`, which make a
  concurrent stream work in `Eff` whatever the unlifting strategy of its
  consumer.
* `Effectful.Streamly.Stream`: `Streamly.Data.Stream.Prelude` for `Eff`,
  with every concurrent combinator wrapped. Deprecated combinators are left
  out.
