# Cancelable

Scala is missing a general purpose `Cancelable` for canceling
running computations, for closing connections, etc. Java does
have the `Closable` interface, but it is related to I/O.

Rough equivalents of Scalax's `Cancelable` interface:

- [java.io.Closable](http://docs.oracle.com/javase/7/docs/api/java/io/Closeable.html),
  pity that this standard interface has improper naming ("cancel" is
  more general than "close") and is about dealing with I/O (since it
  specifies a `throws IOException` in its API)  
- [akka.actor.Cancellable](http://doc.akka.io/api/akka/current/index.html#akka.actor.Cancellable),
  pity that this Akka interface is part of Akka (instead of Scala's standard library)
  and doesn't provide any guarantees (e.g. idempotence)
- [System.IDisposable](http://msdn.microsoft.com/en-us/library/system.idisposable.aspx) from .NET
- [RxJava Subscription](http://netflix.github.io/RxJava/javadoc/rx/subscriptions/package-summary.html)

## Base Interface

See
[scalax.concurrent.Cancelable](https://github.com/monifu/scalax/blob/v0.3/cancelable/shared/src/main/scala/scalax/concurrent/Cancelable.scala):

```scala
package scalax.concurrent

trait Cancelable {
  def cancel(): Boolean
}
```

`Cancelable` objects have a `cancel()` method that can be used for
resource release / cleanup:

1. The `cancel()` method should be idempotent and thread-safe and all
   `Cancelable` implementations should make sure that it
   is. Idempotence means that calling it multiple times has the same
   effect as calling it only once.

2. The `cancel()` method should return `true` if the cancelation
   succeeded, or `false` in case the `Cancelable` was already
   canceled. Because of the thread-safety guarantee, this method
   will return `true` at most once, but is allowed to never return
   `true`.

Because of these properties, we can do things like:

```scala
val gate = Cancelable()
// ...
if (gate.cancel()) {
  println("Code guaranteed to be executed only once")
}
```
   
The companion object of `Cancelable` provides handy helpers for
building references. Constructing a cancelable that executes a piece
of code on `cancel` is easy:

```scala
import scalax.concurrent.Cancelable

val s = Cancelable {
  println("Canceling unit of work ...")
}

// Console session ...

scala> s.cancel()
Canceling unit of work ...
res: Boolean = true

scala> s.cancel() // idempotence guaranteed (nothing happens here)
res: Boolean = false
```

We can also build a `Cancelable` that is already canceled:

```scala
val alreadyCanceled = Cancelable.empty

scala> s.cancel()
res: Boolean = false
```

## BooleanCancelable

A
[BooleanCancelable](https://github.com/monifu/scalax/blob/v0.3/cancelable/shared/src/main/scala/scalax/concurrent/cancelables/BooleanCancelable.scala)
is a `Cancelable` that additionally can be asked if it has been
canceled or not, with the interface being:

```scala
trait BooleanCancelable extends Cancelable {
  def isCanceled: Boolean
  def cancel(): Boolean
}
```

The companion object of `BooleanCancelable` provides handy helpers for building references:

```scala
val s = BooleanCancelable {
  println("Canceling unit of work ...")
}
```


Usage is pretty straightforward:

```
scala> s.isCanceled
res1: Boolean = false

scala> s.cancel()
Canceling unit of work ...
res2: Boolean = true

scala> s.isCanceled
res3: Boolean = true

scala> s.cancel() // idempotence guaranteed (nothing happens here)
res4: Boolean = false
```

By default the `isCanceled` method does give you visibility guarantees
(e.g. a change to `true` will be visible after cancelation), but
because synchronization is expensive `BooleanCancelable` also has a
variant with weak guarantees for `isCanceled`. This is called
(internally) the `WeakBooleanCancelable` and has these rules:

- it cannot execute any piece of code on cancelation
- `cancel()` always returns `false` with no exception
- the internal reference for `isCanceled` has the writes ordered with
  previous operations, but not with subsequent ones. It is not a
  volatile write so it might not become visible, but if its `true`
  value becomes visible for a thread, then it stays that way

Usage:

```scala
val weak = BooleanCancelable.weak()

scala> weak.cancel() // always returns false
res1: Boolean = false

scala> weak.isCanceled // might have visibility problems
res2: Boolean = true
```

The weak version of `BooleanCancelable` is useful sometimes because
the normal version uses an atomic reference internally and works with
compare-and-set operations and that might get expensive for those
cases where you just want a boolean flag and don't care much about
visibility concerns.

## CompositeCancelable

A
[CompositeCancelable](https://github.com/monifu/scalax/blob/v0.3/cancelable/shared/src/main/scala/scalax/concurrent/cancelables/CompositeCancelable.scala)
is an aggregate of `Cancelable` references (to which you can add new
references or remove existing ones) and that are handled in aggregate
when doing a `cancel()`. A `CompositeCancelable` is also a
`BooleanCancelable` with strong guarantees for `isCanceled`.

```scala
val composite = CompositeCancelable()

composite += Cancelable {
  println("Canceling unit of work 1")
}
composite += Cancelable {
  println("Canceling unit of work 2")
}
```

Canceling, as mentioned, works in aggregate, with idempotence preserved:

```
scala> composite.isCanceled
res0: Boolean = false

scala> composite.cancel()
Canceling unit of work 1
Canceling unit of work 2
res1: Boolean = true

scala> composite.isCanceled
res2: Boolean = true

scala> composite.cancel() // is idempotent so nothing happens here
res3: Boolean = false
```

However, if the composite is already canceled when adding a new
reference to it, then the added Cancelable will also get canceled:

```
scala> composite += Cancelable { println("Ooops, canceling this one too...") }
Ooops, canceling this one too...
```

## MultiAssignmentCancelable

A
[MultiAssignmentCancelable](https://github.com/monifu/scalax/blob/v0.3/cancelable/shared/src/main/scala/scalax/concurrent/cancelables/MultiAssignmentCancelable.scala)
represents a `BooleanCancelable` that can hold another `Cancelable`
reference and that can also swap this reference.

```scala
val s = MultiAssignmentCancelable()

// sets the initial value
s := Cancelable { println("Terminating first unit") }
// swaps the value with another one
s := Cancelable { println("Terminating second unit") }
```

On cancel, the boxed reference gets canceled too:

```
scala> s.cancel()
Terminating second unit
res1: Boolean = true

scala> s.cancel() // idempotent, so calling it a second time does nothing
res2: Boolean = false
```

As with the composite, if the `MultiAssignmentCancelable` is already
canceled, then on assignment it cancels the reference being assigned.

```
scala> s := Cancelable { println("Ooops, canceling this one too...") }
Ooops, canceling this one too...
```

## SingleAssignmentCancelable

A
[SingleAssignmentCancelable](https://github.com/monifu/scalax/blob/v0.3/cancelable/shared/src/main/scala/scalax/concurrent/cancelables/SingleAssignmentCancelable.scala)
behaves just like a `MultiAssignmentCancelable`, except that it can be
assigned only once. On a second assignment, it throws an
`IllegalStateException`.

And as with the `MultiAssignmentCancelable`, assigning it after it has
already been canceled, will cancel the reference being assigned.

## RefCountCancelable

A
[RefCountCancelable](https://github.com/monifu/scalax/blob/v0.3/cancelable/shared/src/main/scala/scalax/concurrent/cancelables/RefCountCancelable.scala)
is for those instances in which you need some sort of composite that
`onCancel()` waits after all children cancelables to be canceled too,
before executing its callback.

```scala
import scalax.concurrent.cancelables.RefCountCancelable

val refs = RefCountCancelable { println("Everything was canceled") }

// acquiring two cancelable references
val ref1 = refs.acquireCancelable()
val ref2 = refs.acquireCancelable()

refs.cancel() // <-- starting the cancelation process
refs.isCanceled // <-- true, but the callback hasn't been invoked yet

// after our RefCountCancelable was canceled, this will return
// an already canceled reference
val ref3 = refs.acquireCancelable() 
ref3.isCanceled // <-- true

ref1.isCanceled // <-- still active, so it's false
ref1.cancel() // <-- release reference, nothing happens here

// finally getting rid of the last acquired reference
ref2.cancel() // <-- prints "Everything was canceled"
```

## SerialCancelable

A
[SerialCancelable](https://github.com/monifu/scalax/blob/v0.3/cancelable/shared/src/main/scala/scalax/concurrent/cancelables/SerialCancelable.scala)
represents a `BooleanCancelable` whose underlying cancelable can be
swapped for another cancelable which causes the previous underlying
cancelable to be canceled.

Example:
```scala
val s = SerialCancelable()

s := c1 // sets the underlying cancelable to c1
s := c2 // cancels c1 and swaps the underlying cancelable to c2

s.cancel() // also cancels c2

s := c3 // also cancels c3, because s is already canceled
```