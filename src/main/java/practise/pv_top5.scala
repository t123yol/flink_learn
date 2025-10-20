


package practise

//【导包】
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


//题目：实现一个“实时热门商品”的需求，每隔5分钟输出最近一小时内点击量最多的前5个pv的商品。
//数据头：userId，itemId，categoryId，behavior，timestamp
//翻译后：用户ID、商品ID、类别ID、行为、时间戳

object pv_top5 {
  def main(args: Array[String]): Unit = {
  //【创建一个Flink流式环境】
  val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    //【读取数据】
    val Order_Info = env.readTextFile("input/UserBehavior.csv")
//    Order_Info.print()//测试数据是否读取正常

    //【结合使用增量聚合函数和全窗口函数，包装统计信息】
    val pv_order_info = Order_Info
      .map(data => {
        val temp = data.split(",")                              //因为数据以","分割
        (temp(0).toInt, temp(1).toInt, temp(3), temp(4).toLong)
      })
      .filter(_._3 == "pv")                                     //过滤不是pv的商品
      .assignAscendingTimestamps(_._4)                          //因为timestamp是顺序，所以直接指定为时间戳即可
      .keyBy(_._2)                                              //以商品ID为key进行分组
      .window(SlidingEventTimeWindows.of(Time.hours(1),Time.minutes(5)))//开一个长度为1小时，滑动步长为5分钟的滑动窗口
      .aggregate( new PvidCount,new PvidCountResult)//使用增量聚合函数统计每一个pv商品的点击次数，使用全窗口函数将数据打包为（itemId,count,start,end）
    //【按照窗口信息进行分组提取，排序输出】
    val result_top = pv_order_info
      .keyBy(_._3) //根据窗口结束时间分组
      .process(new Top5)
      .print()

    //【执行任务】
    env.execute()

  }


  //【定义一个增量聚合函数统计每一个pv商品的点击次数】
  class PvidCount extends AggregateFunction[(Int,Int,String,Long),Int,Int] {
    override def createAccumulator(): Int = 0

    override def add(in: (Int, Int, String, Long), acc: Int): Int = acc + 1

    override def getResult(acc: Int): Int = acc

    override def merge(acc: Int, acc1: Int): Int = ???
  }
  //【定义一个全窗口函数将数据打包输出】
  class PvidCountResult extends ProcessWindowFunction[Int,(Int,Int,Long),Int,TimeWindow] {
    override def process(key: Int, context: Context, elements: Iterable[Int], out: Collector[(Int, Int, Long)]): Unit = {
      val count = elements.iterator.next()                        //获得点击数
      val end = context.window.getEnd                             //获得窗口结束时间数据
      out.collect(key,count,end)                                  //返回一个三元组（商品id，pv商品点击次数，窗口结束时间）
    }

  }
  //【定义基本处理函数处理排序Top5】
  class Top5 extends KeyedProcessFunction[Long,(Int,Int,Long),String] {
    var Pv_info_state:ListState[(Int,Int,Long)] = _                //定义一个空状态，临时存储数据
    override def open(parameters: Configuration): Unit ={          //定义输入数据类型
      Pv_info_state = getRuntimeContext.getListState( new ListStateDescriptor[(Int, Int, Long)]("order_info_state",classOf[(Int, Int, Long)]))
    }
    override def processElement(i: (Int, Int, Long), context: KeyedProcessFunction[Long,(Int, Int, Long),String]#Context, collector: Collector[String]): Unit = {
      Pv_info_state.add(i)                                          //将数据存储到空状态
      context.timerService().registerProcessingTimeTimer(i._3 + 1)  //注册一个窗口结束时间1ms之后的定时器
    }

    override def onTimer(timestamp: Long, ctx: KeyedProcessFunction[Long, (Int, Int, Long), String]#OnTimerContext, out: Collector[String]): Unit = {
      val Pv_order_info_list = Pv_info_state.get().toList            //将数据存储为一个列表
      val Top5_data = Pv_order_info_list.sortBy(-_._2).take(5)       //根据count数据进行倒序排列，并提取top5
      val result = new StringBuilder()
      for (i <- Top5_data.indices){
        val tuple = Top5_data(i)
        result.append(s"最近一小时内点击量Top${i+1}")
        result.append(s"商品id是：${tuple._1}")
        result.append(s"点击了${tuple._2}次\n")

      }
      out.collect(result.toString())
    }
  }
}
