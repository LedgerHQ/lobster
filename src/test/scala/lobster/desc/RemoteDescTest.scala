package lobster.desc

import lobster.Version

class RemoteDescTest extends munit.FunSuite:

  val ep1: RemoteDesc.Endpoint =
    RemoteDesc.Endpoint("ep1", "http://localhost:8332", None, None, HealthCheckDesc.AlwaysEnabled, Version.V2)
  val ep2: RemoteDesc.Endpoint =
    RemoteDesc.Endpoint("ep2", "http://localhost:8333", None, None, HealthCheckDesc.AlwaysEnabled, Version.V2)

  def flattenify(ep: RemoteDesc.Endpoint): FlatRemoteDesc.Endpoint =
    FlatRemoteDesc.Endpoint(
      name = ep.name,
      uri = ep.uri,
      path = ep.path.getOrElse(""),
      authToken = ep.authToken.getOrElse(""),
      healthDesc = ep.healthDesc,
      version = ep.version,
      ignoreInvalidCert = ep.ignoreInvalidCert,
      timeout = ep.timeout
    )

  private val flat1 = flattenify(ep1)
  private val flat2 = flattenify(ep2)

  test("Compile simple endpoint") {
    val expected = RemoteDesc.FallBack(ep1, ep2)

    val topology = TopologyDesc.SingleEndpoint(
      Map.empty,
      FlatRemoteDesc.FallBack(flat1, flat2)
    )

    val compiled = TopologyCompiler.compile(topology)

    assertEquals(compiled, Right(expected))
  }

  test("Compile endpoint with reference") {
    val expected = RemoteDesc.FallBack(ep1, ep2)

    val topology = TopologyDesc.SingleEndpoint(
      Map("a" -> flat1, "b" -> flat2),
      FlatRemoteDesc.FallBack(FlatRemoteDesc.Ref("a"), FlatRemoteDesc.Ref("b"))
    )

    val compiled = TopologyCompiler.compile(topology)

    assertEquals(compiled, Right(expected))
  }

  test("Compile endpoint with reference within reference") {
    val expected = RemoteDesc.FallBack(ep1, ep2)

    val topology = TopologyDesc.SingleEndpoint(
      Map(
        "a" -> flat1,
        "b" -> flat2,
        "c" -> FlatRemoteDesc.FallBack(FlatRemoteDesc.Ref("a"), FlatRemoteDesc.Ref("b"))
      ),
      FlatRemoteDesc.Ref("c")
    )

    val compiled = TopologyCompiler.compile(topology)

    assertEquals(compiled, Right(expected))
  }

  test("Compile error: undefined in root") {
    val topology = TopologyDesc.SingleEndpoint(
      Map.empty,
      FlatRemoteDesc.FallBack(FlatRemoteDesc.Ref("a"), flat2)
    )

    val compiled = TopologyCompiler.compile(topology)

    assertEquals(compiled, Left(TopologyCompiler.CompileError.UndefinedReference("a")))
  }

  test("Compile error: undefined in refs") {
    val topology = TopologyDesc.SingleEndpoint(
      Map("a" -> flat1, "b" -> FlatRemoteDesc.Ref("c")),
      FlatRemoteDesc.FallBack(FlatRemoteDesc.Ref("a"), FlatRemoteDesc.Ref("b"))
    )

    val compiled = TopologyCompiler.compile(topology)

    assertEquals(compiled, Left(TopologyCompiler.CompileError.UndefinedReference("c")))
  }
