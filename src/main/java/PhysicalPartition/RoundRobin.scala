package PhysicalPartition
import kafka.ClickSource
import org.apache.flink.streaming.api.scala._
object RoundRobin {
  def main(args: Array[String]): Unit = {
    //轮询分区Round-Robin也是一种常见的重分区方式。简单来说就是“发牌”，按照先后顺序将数据做依次分发
    //rebalance()使用的是 Round-Robin 负载均衡算法，可以将输入流数据平均分配到下游的并行任务中去
    //使用方法：调用 DataStream的.rebalance()方法
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    //读取自定义的数据源
    val stream = env.addSource(new ClickSource)
    //轮询重分区后打印输出
    //stream.rebalance.print("rebalance").setParallelism(4)
    //默认情况下也会有轮询效果，因为轮询是flink的底层分区方式
    stream.print("rebalance").setParallelism(4)

    env.execute()
  }
}
