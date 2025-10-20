package LateDataSolve

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.assigners.{SlidingEventTimeWindows, TumblingEventTimeWindows}
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector

import java.time.Duration

object ProcessLateData {
  def main(args: Array[String]): Unit = {
    val  env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream = env.socketTextStream("chenzepeng5",7777)
      .map(data =>{
        val fields = data.split(",")
        Event(fields(0).trim,fields(1).trim,fields(2).trim.toLong)
      }).assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[Event](Duration.ofSeconds(10))
      .withTimestampAssigner(new SerializableTimestampAssigner[Event] {
        override def extractTimestamp(t: Event, l: Long): Long = t.timestamp
      }))

    //定义一个侧输出流的输出标签
    val outputTag = OutputTag[Event]("late_data")
    //结合使用增量聚合函数和全窗口函数
    val result =  stream.keyBy(_.url)
      .window(TumblingEventTimeWindows.of(Time.seconds(10)))
      //指定窗口允许等待的时间
      .allowedLateness(Time.minutes(1))
      //将迟到的数据输出到侧输出流
      .sideOutputLateData(outputTag)
      .aggregate(new aggerate,new processFunction)

    result.print("result")
    stream.print("input")
    //将侧输出流的数据进行打印输出
    result.getSideOutput(outputTag).print("late date")

    env.execute()
  }
  class aggerate extends AggregateFunction[Event,Long,Long]{

    override def createAccumulator(): Long = 0L

    override def add(in: Event, acc: Long): Long = acc + 1L

    override def getResult(acc: Long): Long = acc

    override def merge(acc: Long, acc1: Long): Long = ???
  }
class processFunction extends ProcessWindowFunction[Long,UrlViewCount,String,TimeWindow] {
  override def process(key: String, context: Context, elements: Iterable[Long], out: Collector[UrlViewCount]): Unit = {
    out.collect(UrlViewCount(key,elements.iterator.next(),context.window.getStart,context.window.getEnd))
  }
}
  case class UrlViewCount(url: String, count: Long, windowStart: Long, windowEnd: Long)
  case class Event(user: String, url: String, timestamp: Long)
}
