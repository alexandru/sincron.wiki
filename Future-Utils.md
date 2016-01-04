## CancelableFuture

Now that we've got a [[Cancelable]], we can build a [CancelableFuture](https://github.com/monifu/scalax/blob/v0.3/future/shared/src/main/scala/scalax/concurrent/CancelableFuture.scala), to represent asynchronous computations that can be canceled, but only if unfinished.

```scala
trait CancelableFuture[+T] extends Future[T] with Cancelable {

  // Overriding methods for getting CancelableFuture in return
  override def map[S](f: (T) => S)(implicit executor: ExecutionContext): CancelableFuture[S] =
    CancelableFuture.wrap(this).map(f)
  // ...    
}
```

We are doing a little OOP trick there, overriding the `Future` methods to make this interface return `CancelableFuture` as result of its operators. And the internal implementation isn't wasteful.

And we can have a builder as well:

```scala
object CancelableFuture {
  /** Builder for a [[CancelableFuture]].
    *
    * N.B. The behavior on `cancelable.cancel()` should be for the `underlying`
    * future to be failed with `scala.concurrent.CancellationException`.
    * Also, canceling an already complete future should do nothing.
    *
    * @param underlying is an underlying `Future` reference that will respond to `onComplete` calls
    * @param cancelable is a [[Cancelable]] that can be used to cancel the active computation
    *                   and that will complete the future with a `CancellationException`
    */
  def apply[T](underlying: Future[T], cancelable: Cancelable): CancelableFuture[T] =
    new Implementation[T](underlying, cancelable)
}
```

This is a little error prone because when canceling such a future we should finish it with a `CancellationException`. But now a user is able to build such futures:

```scala
import scala.duration._
import scala.concurrent.CancellationException
import scalax.concurrent.Scheduler.{global => s}

def delayedExecution[T](delay: FiniteDuration)(f: => T): CancelableFuture[T] = {
  val p = Promise[Int]()
  val task = s.scheduleOnce(1, TimeUnit.SECOND, 
    new Runnable { def run() = p.trySuccess(f) }
 
  val cancelable = Cancelable {
    if (p.tryFailure(new CancellationException))
      task.cancel()
  }

  CancelableFuture(p.future, cancelable)
}
```

## Future Timeouts

```scala
import scalax.concurrent.FutureUtils.ops._

val f = Future.delayedResult(3.seconds)(println("Hello!"))

// If nothing happens, after 10 seconds it is completed 
// with a TimeoutException
f.timeout(10.seconds)
```

Work in progress, to be continued ...