package nt.payment

import java.sql.Connection
import java.sql.DriverManager
import java.sql.ResultSet
import java.util.UUID

/** Just enough JDBC over in-memory H2 to show which writes share a transaction. */
class Db(name: String = UUID.randomUUID().toString()) {
    private val url = "jdbc:h2:mem:$name;DB_CLOSE_DELAY=-1"

    fun <T> tx(block: (Connection) -> T): T =
        DriverManager.getConnection(url).use { c ->
            c.autoCommit = false
            try {
                block(c).also { c.commit() }
            } catch (e: Throwable) {
                c.rollback()
                throw e
            }
        }

    fun exec(sql: String, vararg args: Any?): Int = tx { it.exec(sql, *args) }

    fun <T> query(sql: String, vararg args: Any?, map: (ResultSet) -> T): List<T> = tx { it.query(sql, *args, map = map) }
}

fun Connection.exec(sql: String, vararg args: Any?): Int =
    prepareStatement(sql).use { s ->
        args.forEachIndexed { i, a -> s.setObject(i + 1, a) }
        s.executeUpdate()
    }

fun <T> Connection.query(sql: String, vararg args: Any?, map: (ResultSet) -> T): List<T> =
    prepareStatement(sql).use { s ->
        args.forEachIndexed { i, a -> s.setObject(i + 1, a) }
        s.executeQuery().use { rs -> buildList { while (rs.next()) add(map(rs)) } }
    }
