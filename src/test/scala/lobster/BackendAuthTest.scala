// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import org.http4s.AuthScheme
import org.http4s.BasicCredentials
import org.http4s.Credentials
import org.http4s.headers.Authorization

class BackendAuthTest extends munit.FunSuite {

  test("'Bearer <token>' is sent as a Bearer token") {
    assertEquals(
      BackendAuth.header("Bearer abc.def-ghi"),
      Right(Some(Authorization(Credentials.Token(AuthScheme.Bearer, "abc.def-ghi"))))
    )
  }

  test("'Basic <base64>' is sent as Basic credentials") {
    assertEquals(
      BackendAuth.header("Basic ZXRobm9kZTpzM2NyM3Q="),
      Right(Some(Authorization(BasicCredentials("ethnode", "s3cr3t"))))
    )
  }

  test("a bare base64 token keeps the legacy Basic format") {
    assertEquals(
      BackendAuth.header("ZXRobm9kZTpzM2NyM3Q="),
      Right(Some(Authorization(BasicCredentials("ethnode", "s3cr3t"))))
    )
  }

  test("a bare token that is not base64 sends no header, as before") {
    assertEquals(BackendAuth.header("user:password"), Right(None))
  }

  test("an empty authToken sends no header") {
    assertEquals(BackendAuth.header(""), Right(None))
  }

  test("a scheme without credentials is rejected") {
    assert(BackendAuth.header("Bearer ").isLeft, BackendAuth.header("Bearer ").toString)
  }

  test("control characters are rejected") {
    assert(BackendAuth.header("Bearer abc\r\nX-Injected: 1").isLeft)
  }
}
