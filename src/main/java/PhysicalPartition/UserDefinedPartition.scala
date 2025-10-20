package PhysicalPartition

import kafka.ClickSource
import org.apache.flink.api.common.functions.Partitioner
import org.apache.flink.streaming.api.scala._

//自定义分区partitionCustom(),当Flink提供的所有分区策略都不能满足用户的需求时
//在调用时，方法需要传入两个参数，第一个是自定义分区器（Partitioner）对象，第二个
//是应用分区器的字段，它的指定方式与 keyBy 指定 key 基本一样：可以通过字段名称指定，
//也可以通过字段位置索引来指定，还可以实现一个 KeySelector 接口。
object UserDefinedPartition {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    //读取自定义的数据源clicksource
    val stream = env.fromElements(1,2,3,4,5,6,7,8,9)
    //自定义重分区策略
    stream.partitionCustom(new Partitioner[Int] {
      //策略：根据 key 的奇偶性计算出数据将被发送到哪个分区，奇数输出到2，偶数输出到1
      override def partition(k: Int, i: Int): Int = {k % 2}}
      ,data => data).print("rebalance").setParallelism(4)
    env.execute()
  }
}
