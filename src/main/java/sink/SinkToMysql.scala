package sink

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.connector.jdbc.{JdbcConnectionOptions, JdbcSink, JdbcStatementBuilder}
import org.apache.flink.streaming.api.scala._

import java.sql.PreparedStatement

object SinkToMysql {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
//
//    val stream = env.fromElements(Event("mary","./cart",1000L),
//      Event("bob","./home",2000L),
//      Event("bob","./home",3000L),
//      Event("ai","./opt",4000L),
//      Event("mary","./opt",5000L),
//      Event("mary","./optid=1",6000L),
//      Event("mary","./uta",3000L))
   val stream1 = env.addSource(new ClickSource)
    stream1.print()
    stream1.addSink(
      JdbcSink.sink(
        "INSERT INTO clicks(user,url) VALUES (?,?)",
        new JdbcStatementBuilder[Event]{
          override def accept(t: PreparedStatement, u: Event): Unit = {
            t.setString(1,u.user)
            t.setString(2,u.url)
          }
        },
        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
          .withUrl("jdbc:mysql://chenzepeng5:3306/test")
          .withUsername("root")
          .withPassword("064095")
          .withDriverName("com.mysql.jdbc.Driver")
          .build()
    ))
    env.execute()
  }
}
