package window

import org.apache.flink.streaming.api.scala.StreamExecutionEnvironment

object OtherAPI {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)


  }
}
