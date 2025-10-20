package KeyedState

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.api.common.functions.{AggregateFunction, RichFlatMapFunction}
import org.apache.flink.api.common.state.{AggregatingState, AggregatingStateDescriptor, StateTtlConfig, ValueState, ValueStateDescriptor}
import org.apache.flink.api.common.time.Time
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector
//TTL(状态生存时间)，前面的内容可知，state是用于存储数据，随着时间的推移存储的数据会越来越多，从而导致存储空间的耗尽，一般情况
//下，我们会使用clear()方法清空状态，但有些情况下不能直接清除，所以有一个TTL的机制,但某个数据在状态存在时间超过某个点就会将该数据
//清除，通俗来说:“这个状态数据，最多能保存多久？超过这个时间没用的话，就自动删除，节省内存。”
//
object TTL {
  def main(args: Array[String]): Unit = {
    val env =StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
//TTL的计时是处理时间也就是系统时间,注：TTL只能运用到StateDescriptor上
    val TTL = StateTtlConfig
      .newBuilder(Time.minutes(5))
      //作用:决定什么时候重置TTL计时,下面的内容有OnReadAndWrite、OnCreateAndWrite和Disabled，
      // 第一个是读写状态时重置TTL时间,第二个是写状态时重置TTL时间，
      // 第三个时固定的，无论发生什么操作都不重置TTL时间，除非TTL自己到点重置
      .setUpdateType(StateTtlConfig.UpdateType.OnReadAndWrite)
      //过期数据能否访问，ReturnExpiredIfNotCleanedUp是过期，但没有清理掉就还是能访问，而NeverReturnExpired为过期就不能访问
      .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
      .build()

    env.addSource(new ClickSource)
      .assignAscendingTimestamps(_.timestamp)
      .keyBy(_.url)
      .flatMap(new AvgTime)
      .print()


    env.execute()
  }
  class AvgTime extends RichFlatMapFunction[Event, String] {
//如果要使用TTL，就需要在open函数中使用，不能使用lazy懒加载，这涉及flink的运行环境和Function的运行周期有关
    // lazy的作用是只有第一次使用时才会初始化它的值，而Function的活动周期分为3个阶段:构造函数 → open() → flatMap()
    //其中getRuntimeContect在open()和flatMap()获取,TTL和状态依赖getRuntimeContext,但是lazy无论哪个阶段都有可能执行到
    //这也就导致使用lazy时可能getRuntimeContext还没有呢，也因此会报一个错：IllegalStateException: The runtime context has not been initialize
    //所以要是用lazy就不能使用TTL，而过去使用lazy，主要是依赖计算逻辑，state只是起到了一个存储作用，不依赖于运行周期

    // 定义状态变量
    private var avg: AggregatingState[Event, Long] = _
    private var countState: ValueState[Long] = _

    override def open(parameters: Configuration): Unit = {
      // TTL配置（5分钟）
      val TTL = StateTtlConfig
        .newBuilder(Time.minutes(5))
        .setUpdateType(StateTtlConfig.UpdateType.OnReadAndWrite)
        .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
        .build()

      // 定义 AggregatingStateDescriptor，并设置 TTL
      val avgDesc = new AggregatingStateDescriptor[Event, (Long, Long), Long](
        "avg",
        new AggregateFunction[Event, (Long, Long), Long] {
          override def createAccumulator(): (Long, Long) = (0L, 0L)
          override def add(in: Event, acc: (Long, Long)): (Long, Long) = (acc._1 + in.timestamp, acc._2 + 1)
          override def getResult(acc: (Long, Long)): Long = acc._1 / acc._2
          override def merge(acc1: (Long, Long), acc2: (Long, Long)): (Long, Long) = (acc1._1 + acc2._1, acc1._2 + acc2._2)
        },
        createTypeInformation[(Long, Long)].createSerializer(getRuntimeContext.getExecutionConfig)
      )
      avgDesc.enableTimeToLive(TTL)
      avg = getRuntimeContext.getAggregatingState(avgDesc)

      val countDesc = new ValueStateDescriptor[Long]("count", classOf[Long])
      countDesc.enableTimeToLive(TTL)
      countState = getRuntimeContext.getState(countDesc)
    }

    override def flatMap(in: Event, collector: Collector[String]): Unit = {
      avg.add(in)
      val count = Option(countState.value()).getOrElse(0L)
      countState.update(count + 1)

      if (countState.value() == 5) {
        collector.collect(s"${in.user} 的平均时间戳为: ${avg.get()}")
        countState.clear()
        avg.clear() // 清空聚合状态，避免影响后续计算
      }
    }
  }
}