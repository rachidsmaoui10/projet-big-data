package fr.cytech.integration

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.sql.{Connection, SQLException}
import org.scalatest.funsuite.AnyFunSuite
import scala.collection.mutable.ArrayBuffer

class TransactionSpec extends AnyFunSuite {
  private def connection(
      calls: ArrayBuffer[String],
      failRollback: Boolean = false
  ): Connection = {
    val handler = new InvocationHandler {
      override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef =
        method.getName match {
          case "getAutoCommit" => java.lang.Boolean.TRUE
          case "setAutoCommit" =>
            calls += s"autoCommit=${args(0)}"
            null
          case "commit" =>
            calls += "commit"
            null
          case "rollback" =>
            calls += "rollback"
            if (failRollback) throw new SQLException("rollback impossible")
            null
          case name => throw new UnsupportedOperationException(name)
        }
    }
    Proxy.newProxyInstance(
      classOf[Connection].getClassLoader,
      Array[Class[_]](classOf[Connection]),
      handler
    ).asInstanceOf[Connection]
  }

  test("La publication reussie commit la transaction") {
    val calls = ArrayBuffer.empty[String]
    val conn = connection(calls)
    assert(WarehousePipeline.inTransaction(conn) { 42 } == 42)
    assert(calls.toVector == Vector("autoCommit=false", "commit", "autoCommit=true"))
  }

  test("L'echec de publication declenche un rollback et preserve l'erreur") {
    val calls = ArrayBuffer.empty[String]
    val conn = connection(calls)
    val cause = new SQLException("insertion impossible")

    val observed = intercept[SQLException] {
      WarehousePipeline.inTransaction(conn) { throw cause }
    }

    assert(observed eq cause)
    assert(calls.toVector == Vector("autoCommit=false", "rollback", "autoCommit=true"))
  }

  test("Un rollback en echec ne reactive pas autoCommit") {
    val calls = ArrayBuffer.empty[String]
    val conn = connection(calls, failRollback = true)
    val cause = new SQLException("insertion impossible")

    val observed = intercept[SQLException] {
      WarehousePipeline.inTransaction(conn) { throw cause }
    }

    assert(observed eq cause)
    assert(observed.getSuppressed.length == 1)
    assert(calls.toVector == Vector("autoCommit=false", "rollback"))
  }
}
