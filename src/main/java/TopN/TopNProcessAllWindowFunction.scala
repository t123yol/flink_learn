package TopN

import kafka.ClickSource
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.ProcessAllWindowFunction
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector

import scala.collection.mutable
//有该代码的功能，我们就知道TopN就是取出排名最高的N条数数据
object TopNProcessAllWindowFunction {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

val stream = env.addSource(new ClickSource)
  .assignAscendingTimestamps(_.timestamp)

    //直接开窗统计
    stream.map(_.url)
      .windowAll(SlidingEventTimeWindows.of(Time.seconds(10),Time.seconds(5)))
      .process(new ProcessAllWindowFunction[String,String,TimeWindow] {
        override def process(context: Context, elements: Iterable[String], out: Collector[String]): Unit = {
          //1、统计每个url的访问次数
          //初始化一个map，以url作为key，以count作为value
          val Count = mutable.Map[String,Long]()
          elements.foreach(
            data => Count.get(data) match {
              case Some(count) => Count.put(data,count+1)
              case None => Count.put(data,1L)
            }
          )

          //2、对数据进行排序提取
          val list = Count.toList.sortBy(-_._2).take(2)// -的作用是从大到小排序，不加-则是从小到大

          //3、包装信息打印输出
          val result = new StringBuilder()
          result.append(s"=========窗口：${context.window.getStart} ~~ ${context.window.getEnd}=========\n" )
          for (i <- list.indices){
            val tuple = list(i)
            result.append(s"浏览量Top ${i+1}")
              .append(s"url:${tuple._1}")
              .append(s"浏览量是： ${tuple._2}\n")
          }
          out.collect(result.toString())
        }
      })
      .print()
    env.execute()
  }
}
