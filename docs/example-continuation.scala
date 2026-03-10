type Request = String

case class Response(id: String, data: String)

type Cont = (Response => Unit)

case class Payload(id: String, reqs: List[Request], cont: Cont)

def newID: String = ???

def switchLogic(reqs: List[Request]): List[List[Request]] = ???

def switch(payload: Payload): List[Payload] =
    val cont: Cont = res => payload.cont.apply(res.copy(id = payload.id))
    switchLogic(payload.reqs).map(batch => Payload(newID, batch, cont))