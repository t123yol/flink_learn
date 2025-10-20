package PhysicalPartition

import kafka.ClickSource
import org.apache.flink.streaming.api.scala._

//广播分区broadcast,这种方式其实不应该叫作“重分区”，因为经过广播之后，数据会在不同的分区都保留一份，
// 可能进行重复处理。可以通过调用 DataStream 的 broadcast()方法，将输入数据复制并发送
//到下游算子的所有并行任务中去
object broadcast {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream = env.addSource(new ClickSource)
    stream.broadcast.print("broadcast").setParallelism(4)
    env.execute()
    //全局分区global和广播分区broadcast截然相反，会将所有的输入流数据都发送到下游算子的第一个并行子
    // 任务中去。这就相当于强行让下游任务并行度变成了 1，
  }
}
