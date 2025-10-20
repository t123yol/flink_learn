package PhysicalPartition

import kafka.ClickSource
import org.apache.flink.streaming.api.functions.source.{RichParallelSourceFunction, SourceFunction}
import org.apache.flink.streaming.api.scala._

//重缩放分区（rescale）与rebalance类似，也是发牌的功能，但不同的是当调用 rescale()方法时，
//其实底层也是使用Round-Robin算法进行轮询，但不同的是“发牌人”如果有多个，
//那么 rebalance()的方式是每个发牌人都面向所有人发牌；
// 而rescale()的做法是分成小团体，发牌人只给自己团体内的所有人轮流发牌
object rescale {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    //读取自定义的数据源
    val stream = env.addSource(new RichParallelSourceFunction[Int] {
      override def run(sourceContext: SourceFunction.SourceContext[Int]): Unit = {
        for (i <- 0 to 7){
          //利用运行时上下文的subTask的id,来控制数据由哪个并行子任务生成
          if(getRuntimeContext.getIndexOfThisSubtask == (i + 1) % 2)
          sourceContext.collect(i+1)
        }
      }

      override def cancel(): Unit = ???
    }).setParallelism(2)
    //
    stream.rescale.print("rescale").setParallelism(4)
    env.execute()
  }
}
