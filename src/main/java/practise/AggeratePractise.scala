package practise

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.{ProcessWindowFunction, WindowFunction}
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector
import redis.clients.jedis.ZParams.Aggregate
object AggeratePractise {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream = env.readTextFile("input/student.txt")

    val datastream = stream.map(data =>
    {
      val arr = data.split(" ")
      (arr(0),arr(1),arr(2).toInt,arr(3).toLong)
    })
//将arr(3)设置为时间戳，即事件时间
   val df1 = datastream.assignAscendingTimestamps(_._4)

    df1.keyBy(_._2)
      //：定义一个滑动窗口（SlidingEventTimeWindows），窗口长度为 10 秒，滑动步长为 5 秒，每隔 5 秒计算一次过去 10 秒的数据。
      .window(SlidingEventTimeWindows.of(Time.seconds(10),Time.seconds(5)))
      .aggregate(new avg,new windowFunction)
      .print()

    env.execute()
  }
  //实现增量聚合函数，作用是的得到（总成绩，数据条数）
  class avg extends AggregateFunction[(String,String,Int,Long),(Int,Int),(Int,Int)]{
    //创建并初始化累加器acc(Int,Int)，参数1是成绩，参数2是当前科目的数据条数
    override def createAccumulator(): (Int, Int) = (0,0)

    //添加元素道累加其中,第一个参数是目前已有成绩数据总和，第二个参数每有一条新数据就+1
    override def add(in: (String, String, Int, Long), acc: (Int, Int)): (Int, Int) = (acc._1 + in._3,acc._2 + 1)

    //获取最终的(总成绩，数据条数)
    override def getResult(acc: (Int, Int)): (Int,Int) = (acc._1,acc._2)

    //合并2个累加器
    override def merge(acc: (Int, Int), acc1: (Int, Int)): (Int, Int) = ???
  }
  //在该参数列表中，Double对应AggregateFunction的输出结果，(String, Double, Long, Long)为输出形式（课程名，平均分，窗口开始时间，窗口结束时间），
  //String为课程名称类似于keyby(),TimeWindow为窗口类型，作用是得到平均分并输出

class windowFunction extends ProcessWindowFunction[(Int,Int),(String,Int),String,TimeWindow]{
    override def process(key: String, context: Context, elements: Iterable[(Int, Int)], out: Collector[(String, Int)]): Unit = {

      val (score,count) = elements.iterator.next()

      out.collect(key,(score / count))
    }
  }
    //
  //自定义WindowFunction全窗口函数,该函数只输出（课程名，平均分）
//  class windowFunction extends WindowFunction[Double,(String,Double),String,TimeWindow]{
//    override def apply(key: String, window: TimeWindow, input: Iterable[Double], out: Collector[(String, Double)]): Unit = {
//      out.collect((key, input.iterator.next()))
//    }
//  }
}
