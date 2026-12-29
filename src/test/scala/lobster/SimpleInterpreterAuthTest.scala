// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import lobster.desc.AuthSchemeDesc
import org.http4s.AuthScheme
import org.http4s.BasicCredentials
import org.http4s.Credentials
import org.http4s.headers.Authorization

class SimpleInterpreterAuthTest extends munit.FunSuite {

  test("Bearer sends the token verbatim") {
    assertEquals(
      SimpleInterpreter.authorization(AuthSchemeDesc.Bearer, "abc.def-ghi"),
      Some(Authorization(Credentials.Token(AuthScheme.Bearer, "abc.def-ghi")))
    )
  }

  test("Basic decodes a base64 user:password") {
    assertEquals(
      SimpleInterpreter.authorization(AuthSchemeDesc.Basic, "ZXRobm9kZTpzM2NyM3Q="),
      Some(Authorization(BasicCredentials("ethnode", "s3cr3t")))
    )
  }

  test("Basic with a token that is not base64 sends no header") {
    assertEquals(SimpleInterpreter.authorization(AuthSchemeDesc.Basic, "user:password"), None)
  }

  test("an empty token sends no header, whatever the scheme") {
    assertEquals(SimpleInterpreter.authorization(AuthSchemeDesc.Basic, ""), None)
    assertEquals(SimpleInterpreter.authorization(AuthSchemeDesc.Bearer, ""), None)
  }
}
