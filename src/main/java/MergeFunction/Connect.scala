package MergeFunction

import org.apache.flink.streaming.api.functions._
import org.apache.flink.streaming.api.functions
import org.apache.flink.streaming.api.functions.co.CoMapFunction
import org.apache.flink.streaming.api.scala._

object Connect {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    // 定义2条数据流
    val stream1 = env.fromElements(1,2,3)
    val stream2 = env.fromElements('a','b','c')

    //连接2条流
    //connect可以连接2条不同类型的数据流，当合流时是会将2条流合并在一起并转换为ConnectedStream

    stream1.connect(stream2)
      .map(new CoMapFunction[Int,Char,String]{
        override def map1(in1: Int): String = s"Int:${in1}"

        override def map2(in2: Char): String = s"Char:${in2}"
      } ).print()
    env.execute()
  }
}
