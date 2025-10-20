package window
import BoundedData.Event

import kafka.ClickSource
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector

import java.lang
/*
object FullWindowFunction {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream = env.addSource(new ClickSource)
      .assignAscendingTimestamps(_.timestamp)
    //测试全窗口函数,统计uv
    stream.keyBy((data => "key"))
      .window(TumblingEventTimeWindows.of(Time.seconds(10)))
      .process()

  }
  //自定义实现ProcessWindowFunction
  class UvCountByWindow extends ProcessWindowFunction[Event,String,String,TimeWindow]{
    override def process(key: String, context: ProcessWindowFunction[Event, String, String, TimeWindow]#Context, iterable: lang.Iterable[Event], collector: Collector[String]): Unit = {
      //使用一个set进行去重操作
      var unset = Set[String]()

      //从elements中提取所有数据，依次放入set中去重
      elements.foreach()





    }
  }
}


 */