package MergeFunction
import org.apache.flink.api.common.state.{MapStateDescriptor, ReadOnlyBroadcastState}
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector

object Broadcast {

  // 定义规则的状态描述符
  val ruleStateDescriptor = new MapStateDescriptor[String, Double](
    "RulesBroadcastState",
    TypeInformation.of(classOf[String]),  // 显式指定键的类型信息
    TypeInformation.of(classOf[Double])  // 显式指定值的类型信息
  )

  def main(args: Array[String]): Unit = {
    // 创建执行环境
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    // 1. 模拟主数据流：订单数据 (订单ID, 金额)
    val orderStream: DataStream[(String, Double)] = env.fromElements(
      ("order-1", 100.0),
      ("order-2", 20.0),
      ("order-3", 75.0),
      ("order-4", 15.0)
    )

    // 2. 模拟广播流：规则流（例如：订单金额阈值）
    val ruleStream: DataStream[(String, Double)] = env.fromElements(
      ("threshold", 50.0) // 阈值为50.0
    )

    // 3. 将规则流转换为广播流
    val broadcastStream = ruleStream.broadcast(ruleStateDescriptor)

    // 4. 将主数据流与广播流连接
    val processedStream = orderStream.connect(broadcastStream)
      .process(new BroadcastProcessFunction[(String, Double), (String, Double), String] {

        // 处理主数据流
        override def processElement(
                                     order: (String, Double),
                                     ctx: BroadcastProcessFunction[(String, Double), (String, Double), String]#ReadOnlyContext,
                                     out: Collector[String]
                                   ): Unit = {
          // 获取广播状态
          val broadcastState: ReadOnlyBroadcastState[String, Double] = ctx.getBroadcastState(ruleStateDescriptor)
          val threshold = broadcastState.get("threshold")

          // 根据广播的规则对主数据流进行处理
          if (threshold != null) {
            if (order._2 >= threshold) {
              out.collect(s"${order._1} is a high-value order with amount: ${order._2}")
            } else {
              out.collect(s"${order._1} is a low-value order with amount: ${order._2}")
            }
          } else {
            out.collect(s"${order._1} cannot be processed because no threshold is set.")
          }
        }

        // 处理广播流
        override def processBroadcastElement(
                                              rule: (String, Double),
                                              ctx: BroadcastProcessFunction[(String, Double), (String, Double), String]#Context,
                                              out: Collector[String]
                                            ): Unit = {
          // 更新广播状态
          val broadcastState = ctx.getBroadcastState(ruleStateDescriptor)
          broadcastState.put(rule._1, rule._2)
        }
      })

    // 打印处理结果
    processedStream.print()

    // 执行程序
    env.execute("Flink BroadcastStream Example")
  }
}
