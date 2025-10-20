package Normal

import org.apache.flink.streaming.api.scala._

object test {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val data = env.readTextFile("input/a1.txt")

    val dataStream = data
      .map(data => {
        val arr = data.split(",")
        arr(0) = arr(0).replace("订单信息:","").trim
        (arr(0),arr(1),arr(2))
      })
      .print()

    env.execute()
  }
}
