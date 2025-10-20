package kafka

import BoundedData.Event
import org.apache.flink.streaming.api.scala._

object SourceCustomTest {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    //读取自定义的数据源
    val stream:DataStream[Event] = env.addSource(new ClickSource)
    stream.print()
    env.execute()
  }
}
