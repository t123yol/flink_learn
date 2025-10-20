package KeyedState

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.api.common.functions.{RichFlatMapFunction, RichMapFunction}
import org.apache.flink.api.common.state.{ValueState, ValueStateDescriptor}
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector
//valueState:状态中只保存一个“值”（value）
object ValueState {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    env.addSource(new ClickSource)
      .assignAscendingTimestamps(_.timestamp)
      .keyBy(_.user)
      .process(new Valuestate)
      .print()
env.execute()
  }
  class Valuestate extends  KeyedProcessFunction[String,Event,String]{

    lazy val countstate:ValueState[Long] = getRuntimeContext.getState(new ValueStateDescriptor[Long]("count",classOf[Long])) // 定义值状态，保存当前用户的pv数据

    lazy val timestate:ValueState[Long] = getRuntimeContext.getState(new ValueStateDescriptor[Long]("time-ts",classOf[Long])) // 定义值状态，保存注册的定时器时间戳

    override def processElement(i: Event, context: KeyedProcessFunction[String, Event, String]#Context, collector: Collector[String]): Unit = {
      val count = countstate.value()
      countstate.update(count + 1)                               //每来一条数据就将状态中的count加1

      // 注册定时器，每隔10秒输出1次统计结果
      if(timestate.value() == 0L){
        context.timerService().registerEventTimeTimer(i.timestamp + 10 +1000L)
        //更新状态
        timestate.update(i.timestamp + 10 +1000L)
      }
    }
    //定义定时器触发时的行为
    override def onTimer(timestamp: Long, ctx: KeyedProcessFunction[String, Event, String]#OnTimerContext, out: Collector[String]): Unit = {
       out.collect(s"用户${ctx.getCurrentKey}的pv值为:${countstate.value()}")
      // 清空timestate状态，因为前面条件语句决定了timestate里状态必须是0L，也就是无数据，否则就无法注册定时器，
      timestate.clear()
      //如果选择清空countstate,则代表输出每10秒内所有用户的pv值
      //countstate.clear()
    }
  }
}
