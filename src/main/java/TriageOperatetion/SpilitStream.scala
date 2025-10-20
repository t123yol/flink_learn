package TriageOperatetion

import kafka.ClickSource
import org.apache.flink.streaming.api.scala._

object SpilitStream {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream = env.addSource(new ClickSource)

    //按照不同用户的点击事件，进行分流操作
    val mary_stream = stream.filter(_.user == "Mary")
    val bob_stream = stream.filter(_.user == "Bob")
    val else_stream = stream.filter(data => data.user != "Mary" && data.user != "Bob")

    mary_stream.print("mary")
    bob_stream.print("bob")
    else_stream.print("else")

    env.execute()
  }
}
