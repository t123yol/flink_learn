package MergeFunction

import org.apache.flink.api.common.state.{ValueState, ValueStateDescriptor}
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector
//实时对账
object BillCheck {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    // 1、来自app端的支付日志:(order-id,status,timestamp)
    val stream1 =  env.fromElements(
      ("order-1","successd",1000L),
        ("order-2","successd",2000L)
    ).assignAscendingTimestamps(_._3)

    // 2、来自第三方支付平台的日志项(order-id,status,platform-id,timestamp)
    val stream2 = env.fromElements(
      ("order-1","successd","wechat",3000L),
        ("order-3","successd","alipay",4000L)
    ).assignAscendingTimestamps(_._4)

    //连接2条流进行匹配数据检测
    stream1.connect(stream2)
      .keyBy(_._1,_._1)
      .process(new CoProcessFunction[(String,String,Long),(String,String,String,Long),String] {
//定义状态变量，用来保存已到达的事件
        var appEvent:ValueState[(String,String,Long)] = _
        var ThirdPayEvemt :ValueState[(String,String,String,Long)] = _

        override def open(parameters: Configuration): Unit = {
          appEvent = getRuntimeContext.getState(new ValueStateDescriptor[(String, String, Long)]("app-Event",classOf[(String, String, Long)]))
          ThirdPayEvemt = getRuntimeContext.getState(new ValueStateDescriptor[(String, String, String, Long)]("third-pay",classOf[(String,String,String,Long)]))
        }

        override def processElement1(in1: (String, String, Long), context: CoProcessFunction[(String, String, Long), (String, String, String, Long), String]#Context, collector: Collector[String]): Unit = {
if (ThirdPayEvemt.value() != null){
  collector.collect(s"${in1._1},对账成功")
  //清空状态
  ThirdPayEvemt.clear()
}else{
  // 如果另一条流中的事件没有到达，就注册定时器，开始等待
  context.timerService().registerEventTimeTimer(in1._3+5000)
  //保存当前事件到状态
  appEvent.update(in1)
}
        }
        override def processElement2(in2: (String, String, String, Long), context: CoProcessFunction[(String, String, Long), (String, String, String, Long), String]#Context, collector: Collector[String]): Unit = {
          if (appEvent.value() != null){
            collector.collect(s"${in2._1},对账成功")
            //清空状态
            appEvent.clear()
          }else {
            context.timerService().registerEventTimeTimer(in2._4 + 5000)
            ThirdPayEvemt.update(in2)
          }
        }

        override def onTimer(timestamp: Long, ctx: CoProcessFunction[(String, String, Long), (String, String, String, Long), String]#OnTimerContext, out: Collector[String]): Unit = {
          // 判断状态是否为空，如果为空，说明对应的事件没来
          if(appEvent.value() != null){
            out.collect(s"${appEvent.value()._1},对账失败，第三方平台支付事件未到")
          }
          if(ThirdPayEvemt.value() != null){
            out.collect(s"${ThirdPayEvemt.value()._1},对账失败，app支付事件未到")
          }
          appEvent.clear()
          ThirdPayEvemt.clear()
        }
      }).print()
    env.execute()
   }
}
