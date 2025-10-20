package KeyedState

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.api.common.functions.{AggregateFunction, RichFlatMapFunction}
import org.apache.flink.api.common.state.{AggregatingStateDescriptor, ValueStateDescriptor}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector

//归约状态：类似于值状态（Value），不过需要对添加进来的所有数据进行归约，将归约聚合之后的值作为状态保存下来。只不过它保存的
//的是聚合后的结果，可以理解成一个具备计算能力的状态算子。会边存数据边算结果，存的不是原始数据，而是“聚合后的结果”。
//对用户点击事件流每 5 个数据统计一次平均时间戳。
object AggregateState {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    env.addSource(new ClickSource)
      .assignAscendingTimestamps(_.timestamp)
      .keyBy(_.url)
      .flatMap(new AvgTime)
      .print()

    env.execute()
  }
  class AvgTime extends RichFlatMapFunction[Event,String] {
    //定义一个聚合状态，用来计算平均时间戳，中间累加器保存一个(sum, count)二元组
    lazy val avg = getRuntimeContext.getAggregatingState(new AggregatingStateDescriptor[Event,(Long,Long),Long]("avg",
      new AggregateFunction[Event,(Long,Long),Long] {
        override def createAccumulator(): (Long, Long) = (0L,0L)

        override def add(in: Event, acc: (Long, Long)): (Long, Long) = (acc._1+in.timestamp,acc._2+1)

        override def getResult(acc: (Long, Long)): Long = acc._1/acc._2

        override def merge(acc: (Long, Long), acc1: (Long, Long)): (Long, Long) = ???
      },classOf[(Long,Long)]))

    //定义一个值状态，用于保存当前用户的访问次数
    lazy val countState = getRuntimeContext.getState(new ValueStateDescriptor[Long]("count",classOf[Long]))
    override def flatMap(in: Event, collector: Collector[String]): Unit = {
      avg.add(in)
      val count = countState.value()
      countState.update(count+1)
      //计算窗口的结果
      if(countState.value() == 5){
        collector.collect(s"${in.user}的平均时间为:${avg.get()}")
        //清空状态
        countState.clear()
      }


    }
  }
}
