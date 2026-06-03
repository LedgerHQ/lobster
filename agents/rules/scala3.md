# Scala 3 Best Practices

> **Applies to:** Scala sources (`**/*.scala`, `*.sc`). Read when editing Scala code.

## Domain Modeling

### Prefer strong types over primitives

**NEVER** use raw `String`, `Int`, or `Boolean` where a domain concept is involved. Wrap them in newtypes.

```scala
// ❌ Wrong - primitive obsession
def createUser(name: String, email: String, age: Int): User

// ✅ Correct - domain types
def createUser(name: UserName, email: Email, age: Age): User
```

### Newtypes for zero-cost wrappers

Use `opaque type` (Scala 3 native) or the `newtype` library for zero-cost wrappers. Avoid `case class` wrappers (they allocate and expose `.copy`).

```scala
// ✅ Correct - opaque type, zero allocation
opaque type UserId = Long
object UserId:
  def apply(v: Long): UserId = v
  extension (id: UserId) def value: Long = id

// ❌ Wrong - case class wrapper allocates and leaks .copy
case class UserId(value: Long)
```

### Eliminate boolean blindness

If a boolean parameter or field hides meaning, replace it with a small ADT:

```scala
// ❌ Wrong - what does `true` mean here?
def setActive(user: User, flag: Boolean): User

// ✅ Correct - self-documenting
enum AccountStatus:
  case Active, Suspended

def setStatus(user: User, status: AccountStatus): User
```

### Smart constructors for external input

Validate data at the boundary. Return `Either` or `ValidatedNel` from constructors that accept untrusted input:

```scala
opaque type Email = String
object Email:
  def from(s: String): Either[String, Email] =
    if s.contains("@") then Right(s) else Left(s"Invalid email: $s")
```

## Impure Calls and Effects

**NEVER** call impure functions directly in modules, except `codex-flink` operators where `unsafeRun` is allowed.

| Module | Impure calls | Pattern |
|--------|--------------|---------|
| `codex-core` | Wrap in `Sync.defer` | `Sync.defer(impureCall())` |
| `codex-soupline` | Use Kyo effects | `Sync & Abort[Throwable]` |
| `codex-flink` | Allowed in operators | `effect.unsafeRun` |

```scala
// ✅ Correct - wrap impure calls in Sync.defer
val getHostname: String < Sync = Sync.defer(InetAddress.getLocalHost.getHostName)

// ❌ Wrong - direct impure call
val hostname = InetAddress.getLocalHost.getHostName
```

## No `var` in Pure Modules (TUI, Core)

**NEVER** use `var` in pure functional modules like `codex-tui`. Use immutable patterns instead:

| Pattern | Replace with |
|---------|--------------|
| `var` accumulator in loop | `foldLeft` / `foldRight` |
| Early `return` in loop | `boundary.break` |
| Mutable state | Recursive function or `LazyList` |

```scala
import scala.util.boundary, scala.util.boundary.break

// ✅ Correct - boundary.break for early exit
def setString(x: Int, y: Int, s: String): (Buffer, Int, Int) =
  boundary:
    graphemes(s).foldLeft((this, x)):
      case ((buf, xOffset), g) =>
        if xOffset >= maxX then break((buf, xOffset, y))
        (buf.set(xOffset, y, Cell(g)), xOffset + g.width)
    match
      case (buf, xOffset) => (buf, xOffset, y)
```

## Pattern Matching in For-Comprehensions

Pattern match directly in `<-` bindings — no intermediate binding needed:

```scala
// ✅ Correct - pattern match directly
for
    (start, end, result) <- fetchData().withStartEnd
    (a, b, c)            <- anotherCall()
yield process(result)

// ❌ Wrong - unnecessary intermediate binding
for
    response     <- fetchData().withStartEnd
    (start, end, result) = response
    another      <- anotherCall()
    (a, b, c)    = another
yield process(result)
```

## Uninitialized Variables

Use `scala.compiletime.uninitialized` for uninitialized vars (`= _` is not valid):

```scala
import scala.compiletime.uninitialized

@transient private var client: HttpClient     = uninitialized
@transient private var dispatcher: IORuntime  = uninitialized
```

## Flink 2.x API (Current: 2.2.0)

In Flink 2.x, use `OpenContext` instead of `Configuration` for `open()` method:

❌ **Wrong**:
```scala
import org.apache.flink.configuration.Configuration

override def open(parameters: Configuration): Unit = { ... }
```

✅ **Correct**:
```scala
import org.apache.flink.api.common.functions.OpenContext

override def open(ctx: OpenContext): Unit = { ... }
```

## Type Inference

Prefer explicit types for public APIs, allow inference for local vals:

```scala
// Public: explicit
def fetchBalance(address: String): IO[BigInt] = ...

// Local: inference OK
val result = fetchBalance("0x...")
```

## JSON Return Types

On public helpers that return JSON, use `io.circe.Json` not `String` — prevents accidental drift and makes intent unambiguous.

## Extension Methods

```scala
extension (s: String)
  def hexToLong: Long = java.lang.Long.parseLong(s.stripPrefix("0x"), 16)
```

## Typeclasses: given/using

Use `given`/`using` — never `implicit def`/`implicit val`.

## Avoid Anonymous Tuples

**NEVER** use anonymous tuples `(A, B, C)`. Use **named tuples** (Scala 3.5+) or **case classes**:

| When to use | Type |
|-------------|------|
| Simple, local, 2-3 fields | Named tuple |
| Public API / reused | Case class or enum |
| Pattern matching | Either works |

❌ **Wrong**:
```scala
def getStatus: (String, Style) = ("✓", greenStyle)
val (icon, style) = getStatus  // unclear what each element means

def fetchData: (Int, String, Boolean) = ???  // cryptic
```

✅ **Correct** (named tuple):
```scala
def getStatus: (symbol: String, style: Style) = (symbol = "✓", style = greenStyle)
val status = getStatus
println(status.symbol)  // named access

// Or with type alias
type StatusTuple = (symbol: String, style: Style)
def getStatus: StatusTuple = (symbol = "✓", style = greenStyle)
```

✅ **Correct** (case class / enum for reusable types):
```scala
case class Status(symbol: String, style: Style)
```

**Why**: Named tuples and case classes are self-documenting, refactor-safe, and prevent `_1`/`_2` confusion.

## Collections

Avoid `Array` in Scala code — prefer immutable collections. **Exception: keep `Array` at Java API boundaries** where the API returns or requires it (e.g. `String.split`, `Throwable.getStackTrace`). Converting to a Scala collection at the boundary is only warranted if the downstream code needs collection-specific operations; do not convert just for style.

**NEVER** use `Seq` in public interfaces — it hides semantics (lazy vs eager, indexed vs not, ordering guarantees). Pick a concrete type that expresses the intent:

| Context | Use |
|---------|-----|
| Indexed, fast random access | `Vector` |
| Flink operators | `Vector` (avoid java.util collections) |
| Kyo pipelines | `Chunk` |
| Cats / http4s accumulation | `Chain` (amortized O(1) append) |
| Streaming / unbounded | `fs2.Stream` |
| Performance-critical immutable array | `IArray` |
| Ordered, eager list | `List` |
| Java API boundary (e.g. `getBytes`, `getStackTrace`) | `Array` or `fs2.Chunk` if passed to fs2 |

`Seq` is acceptable only in local, private helper code. Prefer `val Array(a, b) = javaApi(...)` over `.toList` when pattern-matching a fixed-size Java array result.

## Scala-CLI Scripts

### Default Configuration

Always use Java 21 and latest Scala 3:

```scala
//> using scala 3.7.4
//> using jvm 21
```

### Update Dependencies

When you see "outdated" hints, update all dependencies at once:

```bash
scala-cli --power dependency-update script.scala --all
```

This automatically updates all `//> using dep` lines to latest versions.

### Power Mode

For advanced commands (package, dependency-update, etc.), enable power mode:

```bash
# One-time
scala-cli --power <command>

# Permanent
scala-cli config power true
```

### Build Assembly JAR

```bash
scala-cli --power package script.scala -o output.jar --assembly
```

## Compilation Verification: ALWAYS use MCP tools

**ALWAYS verify compilation after making Scala code changes using MCP tools.**

- After editing a single file → `compile-file`
- After changes spanning multiple files → `compile-module`
- Linter ≠ compiler; never claim code is "ready" without compiling.
- Fix compilation errors before proceeding.
