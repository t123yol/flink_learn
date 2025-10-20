package sink

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.connector.jdbc.{JdbcConnectionOptions, JdbcSink, JdbcStatementBuilder}
import org.apache.flink.streaming.api.scala._

import java.sql.PreparedStatement

object SinkToMysql12 {

  def main(args: Array[String]): Unit = {

    val env = StreamExecutionEnvironment.getExecutionEnvironment

    env.setParallelism(1)


//    val stream = env.fromElements(
//      Event("Mary","./home",1000L),
//    Event("Bob","./cart",2000L),
//    Event("Alice", "./prod?id=100", 3000L),
//    Event("Alice", "./prod?id=200", 3500L),
//    Event("Bob","./prod?id=2",2500L),
//    Event("Alice","./prod?id=300",3600L),
//    Event("Bob","./home",3000L),
//    Event("Bob","./prod?id=1", 2300L),
//    Event("Bob","./prod?id=3",3300L)
//    )

    val stream = env.addSource(new ClickSource)
stream.print()
    stream.addSink(
      JdbcSink.sink(
        "insert into clicks(user,url) value(?,?)",
        new JdbcStatementBuilder[Event] {
          override def accept(t: PreparedStatement, u: Event): Unit = {
            t.setString(1,u.user)
            t.setString(2,u.url)
          }
        },
//        原因：useSSL=true时 数据库连接 安全认证不通过
//        解决办法：将useSSL true改为false
        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
          .withUrl("jdbc:mysql://chenzepeng5:3306/test?useSSL=false")
          .withDriverName("com.mysql.jdbc.Driver")
          .withUsername("root")
          .withPassword("064095")
          .build()
      )
    )


    env.execute()



  }

}
