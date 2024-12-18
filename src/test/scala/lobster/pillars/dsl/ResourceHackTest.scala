package lobster.pillars.dsl

import munit.CatsEffectSuite

class ResourceHackTest extends munit.CatsEffectSuite {

  val sut = new ResourceHack

  test("can get a path from a resource file"):
    sut
      .resourcePath("pillars/quickrun.yaml")
      .map: path =>
        assert(path.toString.contains("pillars/quickrun.yaml"))

  test("can get a path from a file system path"):
    sut
      .resourcePath("src/main/resources/pillars/quickrun.yaml")
      .map: path =>
        assert(path.toString.contains("src/main/resources/pillars/quickrun.yaml"))

  test("can get a path from a jar file"):
    sut
      .resourcePath("munit/CatsEffectSuite.tasty")
      .map: path =>
        assert(path.toString.contains("munit/CatsEffectSuite.tasty"))
    sut
      .resourcePath("munit/CatsEffectSuite.class")
      .map: path =>
        assert(path.toString.contains("munit/CatsEffectSuite.class"))

  test("can't get a path from a non-existing file"):
    sut
      .resourcePath("non-existing-file")
      .map: path =>
        assert(path.isEmpty)

}
