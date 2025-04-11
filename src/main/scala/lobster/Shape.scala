package lobster

enum Shape:
  case Single
  case Multiple(n: Int)

  def reshapeAs(pattern: Shape): Option[Shape] =
    (this, pattern) match
      case (Single, Single)           => Some(Single)
      case (Single, Multiple(1))      => Some(Multiple(1))
      case (Multiple(1), Single)      => Some(Single)
      case (Multiple(n), Multiple(m)) => Option.when(n == m)(Multiple(n))
      case _                          => None
