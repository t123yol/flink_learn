package PhysicalPartition
import kafka.ClickSource
import org.apache.flink.streaming.api.scala._

//随机分区shuffle,最简单的分区方式，作用是将数据进行随机打乱，然后均匀地分配到下游算子的任务分区,简单概括起来就是洗牌
//使用方法：直接调用DataStream的shuffle()方法
object suffle {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    //读取自定义的数据源clicksource
    val stream = env.addSource(new ClickSource)

    //将数据进行随机打乱后，均匀分配到任务分区，
    stream.shuffle.print("shuffle").setParallelism(4)

    env.execute()
  }
}
