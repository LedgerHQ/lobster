package lobster.jsonrpc.scanner

import tools.jackson.core.JsonToken

private object ScanDispatch:

  private val TOKEN_CLASS: IArray[Int] = IArray(
    6, // 0  : NOT_AVAILABLE
    6, // 1  : NO_TOKEN
    0, // 2  : START_OBJECT
    1, // 3  : END_OBJECT
    2, // 4  : START_ARRAY
    3, // 5  : END_ARRAY
    4, // 6  : PROPERTY_NAME
    5, // 7  : VALUE_STRING
    5, // 8  : VALUE_NUMBER_INT
    5, // 9  : VALUE_NUMBER_FLOAT
    5, // 10 : VALUE_TRUE
    5, // 11 : VALUE_FALSE
    5, // 12 : VALUE_NULL
    5  // 13 : VALUE_EMBEDDED_OBJECT
  )

  /**
   * Encodes the four dispatch dimensions into a single `Int` in O(1)
   */
  inline def computeKey(
      token: JsonToken,
      scanState: ScanState,
      isSkipping: Boolean,
      hasPrevKey: Boolean
  ): Int =
    (TOKEN_CLASS(token.id() + 1) << 3)
      | (scanState << 2)
      | ((if isSkipping then 1 else 0) << 1)
      | (if hasPrevKey then 1 else 0)

  // token class 0: START_OBJECT
  inline val START_OBJECT_AWAIT_TOP_LEVEL      = 0
  inline val START_OBJECT_IN_ROOT_FLAT         = 4
  inline val START_OBJECT_IN_ROOT_HAS_PREV_KEY = 5
  inline val START_OBJECT_IN_ROOT_SKIPPING     = 6

  // token class 1: END_OBJECT
  inline val END_OBJECT_AWAIT_TOP_LEVEL      = 8
  inline val END_OBJECT_IN_ROOT_FLAT         = 12
  inline val END_OBJECT_IN_ROOT_HAS_PREV_KEY = 13
  inline val END_OBJECT_IN_ROOT_SKIPPING     = 14

  // token class 2: START_ARRAY
  inline val START_ARRAY_AWAIT_TOP_LEVEL      = 16
  inline val START_ARRAY_IN_ROOT_FLAT         = 20
  inline val START_ARRAY_IN_ROOT_HAS_PREV_KEY = 21
  inline val START_ARRAY_IN_ROOT_SKIPPING     = 22

  // token class 3: END_ARRAY
  inline val END_ARRAY_AWAIT_TOP_LEVEL      = 24
  inline val END_ARRAY_IN_ROOT_FLAT         = 28
  inline val END_ARRAY_IN_ROOT_HAS_PREV_KEY = 29
  inline val END_ARRAY_IN_ROOT_SKIPPING     = 30

  // token class 4: PROPERTY_NAME
  inline val PROPERTY_NAME_AWAIT_TOP_LEVEL      = 32
  inline val PROPERTY_NAME_IN_ROOT_FLAT         = 36
  inline val PROPERTY_NAME_IN_ROOT_HAS_PREV_KEY = 37
  inline val PROPERTY_NAME_IN_ROOT_SKIPPING     = 38

  // token class 5: scalar values
  inline val VALUE_AWAIT_TOP_LEVEL      = 40
  inline val OTHER_IN_ROOT_FLAT         = 44
  inline val OTHER_IN_ROOT_HAS_PREV_KEY = 45
  inline val OTHER_IN_ROOT_SKIPPING     = 46

  // token class 6: NOT_AVAILABLE
  inline val NOT_AVAILABLE_AWAIT_TOP_LEVEL      = 48
  inline val NOT_AVAILABLE_IN_ROOT_FLAT         = 52
  inline val NOT_AVAILABLE_IN_ROOT_HAS_PREV_KEY = 53
  inline val NOT_AVAILABLE_IN_ROOT_SKIPPING     = 54
