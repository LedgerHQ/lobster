import cats.effect.IO
import cats.effect.Resource
import fs2.io.file.Path
import pillars.Config.PillarsConfig
import pillars.Config.Reader

class ExperienceTest extends munit.CatsEffectSuite {

  test("experience") {
    val configReader =
      Reader[IO](Path.fromNioPath(java.nio.file.Path.of(ClassLoader.getSystemResource("fallback.lob").toURI)))
    // val configReader = Reader[IO](Path(ClassLoader.getSystemResource("fallback.lob").toURI.getPath))
    val conf = (for _config <- Resource.eval(configReader.read[PillarsConfig])
    yield (_config)).use(IO.pure)
    assertIO(conf, null)
  }
}
