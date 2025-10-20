package KeyedState

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector

//MapState:将对多个键值对（key-value）作为状态整体保存起来，可以认为就是一组 key-value 映射的列表。
//也就是一个key可以对应多个value值，适用于，也就是1对多的场景当你需要为每个 key 维护多个关联数据项，且这些数据可以通过 key 快速查找时，使用 MapState 是最佳选择。
//通俗来说:可以把key当作一个表格,value当作表格内容，你可以通过key找到你需要修改的表格，然后对这个表格进行内容(value)的修改
//该程序演示：模拟窗口的功能
object MapState {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    env.addSource(new ClickSource)
      .assignAscendingTimestamps(_.timestamp)
      .keyBy(_.url)
      .process(new mapFunction(10000L))//模拟1个10秒的滚动窗口
      .print()

    env.execute()
  }
  class mapFunction(size:Long) extends KeyedProcessFunction[String,Event,String] {
    //定义一个映射状态，用于保存每个窗口的pv值
    lazy val total = getRuntimeContext.getMapState(new MapStateDescriptor[Long,Long]("okk",classOf[Long],classOf[Long]))
    override def processElement(i: Event, context: KeyedProcessFunction[String, Event, String]#Context, collector: Collector[String]): Unit = {
      //计算当前数据进入的窗口起始时间戳和结束时间戳
      val start = i.timestamp /size * size//i.timestamp /size用于计算该数据进入到的是那个窗口，因为/是取整的所以不会有浮点数，其结果 * size就是这个窗口的起始时间
      val end = start + size

      //注册一个定时器，用来触发窗口计算
      context.timerService().registerEventTimeTimer(end - 1)

      //更新状态，count+1
      if(total.contains(start)){
        val pv = total.get(start)
        total.put(start,pv+1)
      }else{
        total.put(start,1L)
      }
    }

    override def onTimer(timestamp: Long, ctx: KeyedProcessFunction[String, Event, String]#OnTimerContext, out: Collector[String]): Unit = {
      //定时器触发时，窗口输出结果
      val start = timestamp +1 - size//当前窗口的起始位置

      val pv = total.get(start)

      out.collect(s"url: ${ctx.getCurrentKey}浏览量为${pv},窗口:${start} - ${start + size}")

      //销毁当前窗口
      total.remove(start)
    }
  }
}
