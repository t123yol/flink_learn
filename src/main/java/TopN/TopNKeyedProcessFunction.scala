package TopN

import kafka.ClickSource
import BoundedData.Event
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.state.{ListState, ListStateDescriptor}
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector

import scala.collection.convert.ImplicitConversions.`iterable AsScalaIterable`

object TopNKeyedProcessFunction {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream = env.addSource(new ClickSource)
      .assignAscendingTimestamps(_.timestamp)

    //1、结合使用增量聚合函数和窗口函数，统计每个url的访问次数
    val df1 = stream.keyBy(_.url)
      .window(SlidingEventTimeWindows.of(Time.seconds(10),Time.seconds(5)))
      .allowedLateness(Time.seconds(5))
      .aggregate(new aggregate,new processFuntion)
    //2、按照窗口信息进行分组聚合，排序输出
    val result = df1.keyBy(_.windowEnd)
      .process(new TopN(2))
    result.print()
env.execute()
  }
  class aggregate extends AggregateFunction[Event,Long,Long]{
    override def createAccumulator(): Long = 0L

    override def add(in: Event, acc: Long): Long = acc + 1L

    override def getResult(acc: Long): Long = acc

    override def merge(acc: Long, acc1: Long): Long = ???
  }
  class processFuntion extends ProcessWindowFunction[Long,count,String,TimeWindow]{
    override def process(key: String, context: Context, elements: Iterable[Long], out: Collector[count]): Unit = {
      out.collect(count(key,elements.iterator.next(),context.window.getStart,context.window.getEnd))
    }
  }
//实现自定义KeyedProcessFunction
  class TopN(i: Int) extends KeyedProcessFunction[Long,count,String]{
  //声明列表状态
  var countListState:ListState[count] = _
  override def open(parameters: Configuration): Unit = {
     countListState = getRuntimeContext.getListState(new ListStateDescriptor[count]("list_state",classOf[count]))
  }

  override def processElement(i: count, context: KeyedProcessFunction[Long, count, String]#Context, collector: Collector[String]): Unit = {
//每来一个数据，直接放入ListState中
    countListState.add(i)
    //注册一个窗口结束时间1ms之后的定时器
    context.timerService().registerEventTimeTimer(i.windowEnd + 1)
  }
//触发定时器时所要做的操作
  override def onTimer(timestamp: Long, ctx: KeyedProcessFunction[Long, count, String]#OnTimerContext, out: Collector[String]): Unit = {
    //先把数据提取出来放到List里
   val countList =  countListState.get().toList
    val topList = countList.sortBy(-_.count).take(i)
    //结果包装输出
    val result = new StringBuilder()
    result.append(s"=========窗口:${timestamp - 1 - 10000} ~ ${timestamp-1}===========\n")
    for (i <- topList.indices){
      val ViewCount = topList(i)
      result.append(s"浏览量Top ${i+1}")
        .append(s"url:${ViewCount.url}")
        .append(s"浏览量：${ViewCount.count}\n")
    }
out.collect(result.toString())
  }
}
  case class count(url : String,count:Long,windowStart:Long,windowEnd:Long)
}
