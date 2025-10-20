package WaterMark

import BoundedData.Event
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, TimestampAssigner, TimestampAssignerSupplier, Watermark, WatermarkGenerator, WatermarkGeneratorSupplier, WatermarkOutput, WatermarkStrategy}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector

import java.time.Duration



object WaterMarkTest {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
env.getConfig.setAutoWatermarkInterval(500L)

//    val stream = env.fromElements(Event("mary","./cart",1000L),
//      Event("bob","./home",2000L),
//      Event("bob","./home",3000L),
//      Event("ai","./opt",4000L),
//      Event("mary","./opt",5000L),
//      Event("mary","./optid=1",6000L),
//      Event("mary","./uta",3000L))
    val stream = env.socketTextStream("chenzepeng5",7777)
      .map(data => {
        val fields = data.split(",")
        Event(fields(0).trim,fields(1).trim,fields(2).trim.toLong)
      })
    //1、有序的水位线生成策略
    stream.assignTimestampsAndWatermarks(WatermarkStrategy.forMonotonousTimestamps[Event]()
    .withTimestampAssigner(
      new SerializableTimestampAssigner[Event] {
        override def extractTimestamp(t: Event, l: Long): Long = t.timestamp
      }
    ))
    //2、乱序的水位线生成方法
    stream
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[Event](Duration.ofSeconds(5))
      .withTimestampAssigner(
      new SerializableTimestampAssigner[Event] {
        override def extractTimestamp(t: Event, l: Long): Long = t.timestamp
      }
    ))
      .keyBy(_.user)
      .window(TumblingEventTimeWindows.of(Time.seconds(10)))
      .process(new WatermarkWindowResult)
    //3、自定义水位线的生成
    stream.assignTimestampsAndWatermarks(new WatermarkStrategy[Event] {
      override def createTimestampAssigner(context: TimestampAssignerSupplier.Context): TimestampAssigner[Event] = {
         new SerializableTimestampAssigner[Event] {
           override def extractTimestamp(t: Event, l: Long): Long = t.timestamp
         }
      }

      override def createWatermarkGenerator(context: WatermarkGeneratorSupplier.Context): WatermarkGenerator[Event] = {
        new WatermarkGenerator[Event] {
          val delay = 5000L

          var maxTs = Long.MinValue + delay + 1

          override def onEvent(t:Event,l:Long,watermarkOutput: WatermarkOutput):Unit ={
            maxTs = math.max(maxTs,t.timestamp)
          }

          override def onPeriodicEmit(watermarkOutput: WatermarkOutput): Unit = {
            val watermark = new Watermark(maxTs - delay - 1)
            watermarkOutput.emitWatermark(watermark)
          }
        }

      }
    })
env.execute()
  }
  //实现自定义的全窗口函数
  class WatermarkWindowResult extends ProcessWindowFunction[Event,String,String,TimeWindow]{
    override def process(key: String, context: Context, elements: Iterable[Event], out: Collector[String]): Unit = {
      //提取信息
      val start = context.window.getStart
      val end = context.window.getEnd
      val count = elements.size

      //增加水位线信息
      val current = context.currentWatermark

      out.collect(s"窗口$start ~ $end,用户 $key 的活跃度 $count,现在的水位线的$current")
    }
  }
}
