Scalax's `Scheduler` and [[Cancelable]] are inspired by .NET's
[Reactive Extensions](https://rx.codeplex.com/) and Netflix's
[RxJava](https://github.com/Netflix/RxJava) and are cross-compiled to
[Scala.js](scala-js.org) for also targeting JavaScript runtimes.

## Status Quo

Sometimes you need to schedule units of computation to execute
asynchronously, like on a different thread, or in a different
thread-pool. Towards this purpose we can use an
[ExecutionContext](http://www.scala-lang.org/api/current/#scala.concurrent.ExecutionContext)
from Scala's standard library, as in:

```scala
import scala.concurrent.ExecutionContext.Implicits.global

global.execute(new Runnable {
  def run(): Unit = {
    println("Executing asynchronously ...")
  }
})
```

An `ExecutionContext` is too limited, having the following problems:

1. It cannot execute things with a given delay
2. It cannot execute units of work periodically (e.g. once every
   second)
3. The `execute()` method doesn't return a token you could use to
   cancel the pending execution of a task

Developers using Akka do have a
[nicer interface](http://doc.akka.io/docs/akka/current/scala/scheduler.html)
that solve the above problems in the form of
[akka.actor.Scheduler](http://doc.akka.io/api/akka/current/index.html#akka.actor.Scheduler),
so you can do this:

```scala
val task: akka.actor.Cancellable =
  ActorSystem("default").scheduler.scheduleOnce(1.second) {
    println("Executing asynchronously ...")
  }

// canceling it before execution happens
task.cancel()
```

There are problems with the above approach - Akka's Scheduler is an
integral part of Akka's actors system and their usage implies a
dependency on Akka, which is a pretty heavy dependency and there's no
good reason for that, Cancelables are useful outside the context of
Schedulers or Akka and in terms of the API, as you'll see, we can do
better.

Another approach is to use a
[ScheduledExecutorService](http://docs.oracle.com/javase/7/docs/api/java/util/concurrent/ScheduledExecutorService.html)
from Java's standard library and is fairly capable and standard,
however the API is not idiomatic Scala, with the results returned
being of type
[j.u.c.ScheduledFuture](http://docs.oracle.com/javase/7/docs/api/java/util/concurrent/ScheduledFuture.html),
which are pretty heavy and have nothing to do with Scala. Plus we want
to support Scala.js.

## Scalax's Scheduler

A
[Scheduler](https://github.com/monifu/scalax/tree/v0.3/scheduler/shared/src/main/scala/scalax/concurrent/Scheduler.scala)
is a super-set of a
[scala.concurrent.ExecutionContext](http://www.scala-lang.org/api/current/#scala.concurrent.ExecutionContext).

### Full interface

```scala
trait UncaughtExceptionReporter {
  def reportFailure(ex: Throwable): Unit
}

trait Scheduler extends ExecutionContext with UncaughtExceptionReporter {
  // inherited
  def execute(runnable: Runnable): Unit
  def reportFailure(t: Throwable): Unit
  
  def scheduleOnce(r: Runnable): Cancelable
  def scheduleOnce(initialDelay: Long, unit: TimeUnit, r: Runnable): Cancelable
  def scheduleWithFixedDelay(initialDelay: Long, delay: Long, unit: TimeUnit, r: Runnable): Cancelable
  def scheduleAtFixedRate(initialDelay: Long, period: Long, unit: TimeUnit, r: Runnable): Cancelable
  def currentTimeMillis(): Long
}
```

### Initialization

On top of the JVM, to get an instance is easy:
```scala
import scalax.concurrent.Scheduler.Implicits.global
```

This global `Scheduler` is what you get when calling `Scheduler.apply`
with
[ExecutionContext.Implicits.global](http://www.scala-lang.org/api/current/#scala.concurrent.ExecutionContext$$Implicits$)
as an execution context to execute tasks and a default one threaded
[j.u.c.ScheduledThreadPoolExecutor](http://docs.oracle.com/javase/7/docs/api/java/util/concurrent/ScheduledThreadPoolExecutor.html)
instance for scheduling delayed or periodic tasks.

You can construct your own instances like so:

```scala
import scalax.concurrent.Scheduler

// From an ExecutionContext ...
val s1 = Scheduler(ExecutionContext.Implicits.global)

// Backed by a ForkJoin thread-pool,
// and the default ScheduledExecutorService
val s2 = Scheduler.computation(parallelism = 10)

// Backed by an unbounded CachedThreadPool meant for I/O,
// and the default ScheduledExecutorService
val s3 = Scheduler.io(name = "my-io")

// Backed by a SingleThreadScheduledExecutor
val s4 = Scheduler.singleThread(name="my-thread")
```

You can of course go with whatever thread-pools you want:

```scala
import java.util.concurrent.Executors
import scala.concurrent.ExecutionContext
import scalax.concurrent.Scheduler

val s = Scheduler(
  executor = Executors.newSingleThreadScheduledExecutor(),
  ec = ExecutionContext.Implicits.global
)
```

### Immediate execution

In addition to the plain `execute(Runnable)` inherited from
`ExecutionContext`, you also have a variant called `scheduleOnce` that
returns a `Cancelable` and that schedules a piece of work for
immediate execution on our thread-pool, with this signature:

```scala
trait Scheduler {
  def scheduleOnce(r: Runnable): Cancelable
}
```

Sample:

```scala
import scalax.concurrent.Scheduler.{global => s}

val task = s.scheduleOnce(new Runnable {
  def run() = println("Hello world")
})

// in case we want to cancel the pending execution, in case
// it hasn't executed yet 
task.cancel()
```

### Delayed execution

You can also schedule units of computation with a delay,
having this signature:

```scala
trait Scheduler {
  def scheduleOnce(initialDelay: Long, unit: TimeUnit, r: Runnable): Cancelable
}
```

Sample:

```scala
import monifu.concurrent.Scheduler.{global => s}

val task = s.scheduleOnce(1, TimeUnit.SECONDS,
  new Runnable { def run() = println("Hello!") })

// in case we want to cancel the pending execution
task.cancel()
```

The above schedules a computation to run after 1 second since now. The
returned token is a `Cancelable` that can be used to cancel the
pending execution.

### Repeated execution, either with fixed delay, or at a fixed rate

We've got the following methods:

```scala
trait Scheduler {
  def scheduleWithFixedDelay(initialDelay: Long, delay: Long, unit: TimeUnit, r: Runnable): Cancelable
  def scheduleAtFixedRate(initialDelay: Long, period: Long, unit: TimeUnit, r: Runnable): Cancelable
}
```

Sample:

```scala
import scalax.concurrent.Scheduler.{global => s}

// Fixed delay means that a delay of exactly 2 seconds
// will be inserted between 2 subsequent invocations ...
val task1 = s.scheduleWithFixedDelay(1, 2, TimeUnit.SECONDS,
  new Runnable { def run() = println("Hello world") })

// in case we want to cancel the execution of this periodic task
task1.cancel()

// Fixed rate scheduling is also about periodic execution,
// but the scheduling tries to take the duration of the previous
// invocation into account and substract that from the next delay
val task2 = s.scheduleAtFixedRate(1, 2, TimeUnit.SECONDS,
  new Runnable { def run() = println("Hello world") })

// in case we want to cancel the execution of this periodic task
task2.cancel()
```

The above will print `"Hello world"` after 1 second (the initial
delay) and then every 2 seconds after that. Successive executions of a
task scheduled with `scheduleAtFixedRate()` or of
`scheduleWithFixedDelay()` do NOT overlap.

### Parametrized Time

The `Scheduler` comes with a `currentTimeMillis`, to be used for measuring time, 
instead of using `System.currentTimeMillis` directly.

This is because we can then control what the business logic sees. And for example
we can have a [TestScheduler](https://github.com/monifu/scalax/blob/v0.3/scheduler/shared/src/main/scala/scalax/concurrent/schedulers/TestScheduler.scala) that can simulate the passing of time and that 
allows us to test delays with precision and that works both 
on top of the JVM and on top of Scala.js:

```scala
val s = TestScheduler()
s.scheduleOnce(1, TimeUnit.HOURS, 
  new Runnable { def run() = println("Enough!") })

s.tick(1.hour) // should print "Enough!"
```