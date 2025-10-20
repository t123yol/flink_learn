package Transformation

import BoundedData.Event
import org.apache.flink.api.common.functions.MapFunction
import org.apache.flink.streaming.api.scala._

object map {
  //map()是大家非常熟悉的大数据操作算子，主要用于将数据流中的数据进行转换，形成新
  //的数据流。简单来说，就是一个“一一映射”，消费一个元素就产出一个元素，
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    //1、从元素中读取数据
    val stream = env.fromElements(Event("mary","./home",1000L),
      Event("bob",",/cart",2000L))
    //提取每次点击事件用户名
    //1、使用lamda表达式
    stream.map(_.user).print("1")

    //2、使用匿名函数
    stream.map(new MapFunction[Event, String] {
      override def map(t: Event): String = null
    }).print("2")


    env.execute()
  }
  //mapfunction的参数1：输入数据的数据类型，参数2：输出数据的数据类型
 // class UserExtractor extends MapFunction[Event,String]{
   // override def map(t: Event): String = t.user

}
