package MergeFunction

import BoundedData.Event
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector

object Union {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    //读取两条流进行合并
    val stream = env.socketTextStream("chenzepeng5",7777)
      .map(data => {
        val fields = data.split(",")
        Event(fields(0).trim,fields(1).trim,fields(2).trim.toLong)
      })
      .assignAscendingTimestamps(_.timestamp)

    val stream1 = env.socketTextStream("chenzepeng5",8888)
      .map(data => {
        val fields = data.split(",")
        Event(fields(0).trim,fields(1).trim,fields(2).trim.toLong)
      })
      .assignAscendingTimestamps(_.timestamp)
    //union：直接将多个数据流合并到一起，但要求每个数据的数据类型是一致的
    //水位线的进展必须是多个水位线的齐头并进
    stream1.union(stream)
      .process(new ProcessFunction[Event,String]{
        override def processElement(i: Event, context: ProcessFunction[Event, String]#Context, collector: Collector[String]): Unit = {
          collector.collect(s"当前水位线:${context.timerService().currentWatermark()}")
        }
      }).print()

    env.execute()
  }
}
