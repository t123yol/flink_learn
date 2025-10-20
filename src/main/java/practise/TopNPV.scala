package practise

import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.state.{ListState, ListStateDescriptor}
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.{ProcessWindowFunction, WindowFunction}
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector

import java.sql.Timestamp
import scala.collection.convert.ImplicitConversions.`iterable AsScalaIterable`
//实现一个“实时热门商品”的需求，每隔5分钟输出最近一小时内点击量最多的前5个pv的商品。
//创建一个case class类
case class url(userId:Long,itemId:Long,categoryId:Long,behavior:String,timestamp:Long)
case class count(item:Long,count:Long,windowEnd:Long)
object TopNPV {
    def main(args: Array[String]): Unit = {
      val env = StreamExecutionEnvironment.getExecutionEnvironment
      env.setParallelism(1)

      val data = env.readTextFile("input/UserBehavior.csv")                         //读取数据样例的数据

      val dataStream = data.map(                                                    //将数据转换成所需要的格式，题目要求的是“pv”，对数据进行过滤
        data => {
          val arr = data.split(",")
          url(arr(0).toLong,arr(1).toLong,arr(2).toLong,arr(3),arr(4).toLong*1000)   //*1000的目的是使数据从秒级，变为毫秒级，后续的方法都是以毫秒级为运行逻辑
        }
      ).assignAscendingTimestamps(_.timestamp)
        .filter(_.behavior == "pv")                                                 //过滤掉点击的不是pv的数据
        .keyBy(_.itemId)
        .window(SlidingEventTimeWindows.of(Time.hours(1),Time.minutes(5)))         //每隔5分组输出最近1小时内
        .aggregate(new aggregate, new windowFunction)
        .keyBy(_.windowEnd)
        .process(new TopN(5))
        .print()
      env.execute()
    }
   //定义一个增量聚合函数用于统计每个商品的pv点击量
    class aggregate extends AggregateFunction[url,Long,Long]{
      override def createAccumulator(): Long = 0L

      override def add(in: url, acc: Long): Long = acc + 1L

      override def getResult(acc: Long): Long = acc

      override def merge(acc: Long, acc1: Long): Long = ???
    }
//定义一个windowFunction方法用于打包输出数据
    class windowFunction extends ProcessWindowFunction[Long,count,Long,TimeWindow]{
      override def process(key: Long, context: Context, elements: Iterable[Long], out: Collector[count]): Unit = {
        out.collect(count(key,elements.iterator.next(),context.window.getEnd))        //返回三元组的内容为（商品ID,商品pv的点击次数,窗口关闭时间）
      }
    }
  //定义一个TopN方法用于得出排序TopN

  class TopN(i: Int) extends KeyedProcessFunction[Long,count,String]{
    //定义一个lazy的liststate,只有运行到该代码是才会初始化，没有使用就不会初始化,用于保存数据，
    lazy val listState:ListState[count] = getRuntimeContext.getListState[count](new ListStateDescriptor[count]("list-state",classOf[count]))
//用于设定存储数据，以及设定定时器
    override def processElement(i: count, context: KeyedProcessFunction[Long, count, String]#Context, collector: Collector[String]): Unit = {
      listState.add(i)
      context.timerService().registerEventTimeTimer(i.windowEnd + 1)
    }
//用于设定触发定时器后的行为
    override def onTimer(timestamp: Long, ctx: KeyedProcessFunction[Long, count, String]#OnTimerContext, out: Collector[String]): Unit = {
      val list = listState.get().toList.sortBy(-_.count).take(i)
      listState.clear()
      val result = new StringBuilder()
      result.append(new Timestamp(timestamp - 1))
      for (i <- list.indices ){
        val viewcount = list(i)
        result.append(s"最近1小时内点击量Top${i + 1},商品ID为${viewcount.item},点击量为${viewcount.count}\n")
      }
      out.collect(result.toString())
    }
  }



//  class TopN(i:Int) extends KeyedProcessFunction[Long,count,String]{
//   var liststate:ListState[count] = _                                               //初始化一个空列表，用于存放列表状态
//    override def open(parameters: Configuration): Unit = {
//      liststate = getRuntimeContext.getListState(new ListStateDescriptor[count]("list_state",classOf[count]))
//    }
//
//    override def processElement(i: count, context: KeyedProcessFunction[Long, count, String]#Context, collector: Collector[String]): Unit = {
//      liststate.add(i)                                                               //每来一个数据，就存放进列表中
//      context.timerService().registerEventTimeTimer(i.windowEnd + 1)                  //注册一个时间定时器，时间为窗口结束后的1ms
//    }
//       //定义触发定时器后会发生的行为
//    override def onTimer(timestamp: Long, ctx: KeyedProcessFunction[Long, count, String]#OnTimerContext, out: Collector[String]): Unit = {
//      val countlist = liststate.get().toList                                         //将数据存储为一个列表
//      val topList = countlist.sortBy(-_.count).take(i)                              //对列表中的数据进行升序排序，并取当中前i条
//      // val topList = countlist.sortBy(_.count).reverse.take(i)
//      liststate.clear()                                                             //清空当前1个小时的状态，防止和后一个小时的状态混合，使用位置通常是在排序完和取数据后，
//      val result = new StringBuilder()                                               //将排序的数据强制转成String
//
//      result.append(s"=========窗口:${timestamp - 1 - 10000} ~ ${timestamp-1}===========\n").append(new Timestamp(timestamp -1)).append("\n")
//      for (i <- topList.indices){
//        val viewcount = topList(i)
//        result
//          .append(s"最近一小时内点击量Top${i+1}")
//          .append(s"的商品ID是${viewcount.item}")
//          .append(s"点击量为${viewcount.count}\n")
//      }
//      out.collect(result.toString())
//    }
//  }
}
