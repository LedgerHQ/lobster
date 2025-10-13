//> using jar "../target/lobster-uber.jar"
import lobster.ParserMode.Strict
import lobster.scripting.dsl.*

val backend = endpoint("my-service", "http://localhost:9996")

startProxy(backend, parsingRequest = Strict)