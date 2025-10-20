package ProcessFunction

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.functions.source.SourceFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector
//事件时间定时器与水位线相关，可以说定时器的触发是基于水位线的时间戳
object KeyProcessFunctionEventTimeTimer {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream = env
     // .addSource(new ClickSource)
     .addSource(new Custom)
      .assignAscendingTimestamps(_.timestamp)

    stream.keyBy(data => true)
      .process(new KeyedProcessFunction[Boolean,Event,String] {
        override def processElement(i: Event, context: KeyedProcessFunction[Boolean, Event, String]#Context, collector: Collector[String]): Unit = {
          val currentTime = context.timerService().currentWatermark()//事件时间对应水位线
          collector.collect("数据到达，当前时间是:"+currentTime+",当前数据时间是："+i.timestamp)
          //注册一个5秒之后的定时器
          context.timerService().registerEventTimeTimer(currentTime+5*1000)
        }

        override def onTimer(timestamp: Long, ctx: KeyedProcessFunction[Boolean, Event, String]#OnTimerContext, out: Collector[String]): Unit = {
          out.collect("定时器触发，触发时间为："+ timestamp)
        }
      }).print()
    env.execute()
  }
  class Custom extends SourceFunction[Event]{
    override def run(sourceContext: SourceFunction.SourceContext[Event]): Unit = {
      //直接发出测试数据
      sourceContext.collect(Event("Mary","./home",1000L))
      //间隔5秒
      Thread.sleep(5000)
      //继续发出测试数据
      sourceContext.collect(Event("Mary","./home",2000L))
      Thread.sleep(5000)

      sourceContext.collect(Event("Mary","./home",6000L))
      Thread.sleep(5000)
    }

    override def cancel(): Unit = ???
  }
}
