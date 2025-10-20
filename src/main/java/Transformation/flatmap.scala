package Transformation

import BoundedData.Event
import org.apache.flink.streaming.api.scala._
import org.apache.flink.api.common.functions.{FilterFunction, FlatMapFunction}
import org.apache.flink.util.Collector
object flatmap {
//flatMap()操作又称为扁平映射，主要是将数据流中的整体（一般是集合类型）拆分成一个一个的个体使用。
  // 消费一个元素，可以产生 0 到多个元素。因此可看作会进行2步操作，第一步是拆分flattrn，按照某种规则
  //对数据进行打散拆分，第二步是映射map，对拆分后的元素进行转换处理
def main(args: Array[String]): Unit = {
  val env = StreamExecutionEnvironment.getExecutionEnvironment
  env.setParallelism(1)

  val stream = env.fromElements(Event("mary","./host",1000L),
    Event("ai","./uiaa",2000L),
    Event("alice","./cart",4000L))

  //测试灵活的输出形式
   stream.flatMap(new MyFlatMap).print()
  env.execute()
}
  //自定义实现FlatMapFunction
  class MyFlatMap extends FlatMapFunction[Event,String]{
    override def flatMap(t: Event, collector: Collector[String]): Unit = {
      //如果当前数据是mary的点击事件，那么就直接输出user
      if (t.user == "mary"){
        collector.collect(t.user)
      }
      //如果是ai的点击事件，那么就直接输出user和url
      else if(t.user == "ai"){
        collector.collect(t.user)
        collector.collect(t.url)
      }
    }
  }
}
