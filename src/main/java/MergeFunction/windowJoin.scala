package MergeFunction

import org.apache.flink.api.common.functions.JoinFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time

object windowJoin {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream1 = env.fromElements(
      ("a",1000L),
      ("b",2000L),
      ("a",1000L),
      ("b",2000L)
    ).assignAscendingTimestamps(_._2)

    val stream2 = env.fromElements(
      ("a",3000L),
      ("b",3000L),
      ("a",4000L),
      ("b",5000L)
    ).assignAscendingTimestamps(_._2)

    stream1.join(stream2)
      .where(_._1)
      .equalTo(_._1)
      .window(TumblingEventTimeWindows.of(Time.seconds(5)))
      .apply(new JoinFunction[(String,Long),(String,Long),String] {
        override def join(in1: (String, Long), in2: (String, Long)): String = {
          in1 + "->" + in2
        }
      }).print()

    env.execute()
  }
}
