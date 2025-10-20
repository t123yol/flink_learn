package UserDefinedFunction
//“富函数类”也是 DataStream API 提供的一个函数类的接口，所有的 Flink 函数类都有其
//Rich版本(也就是比普通的函数类具有更多的功能)，富函数类可以获取运行环境的上下文，并拥有一些生命周
//期方法，所以可以实现更复杂的功能。
import BoundedData.Event
import org.apache.flink.api.common.functions.RichMapFunction
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.scala._
object RichFunctionClasses {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(2)

    val stream = env.fromElements(Event("mary","./cart",1000L),
      Event("bob","./home",2000L),
      Event("bob","./home",3000L),
      Event("ai","./opt",4000L),
      Event("mary","./opt",5000L),
      Event("mary","./optid=1",6000L),
      Event("mary","./uta",3000L))

    //自定义一个RichMapFunction，测试富函数类的功能，例如：RichMapFunction、RichFilterFunction、RichReduceFunction
    //如果是用常规的map函数类，则会导致执行效率下降、资源的浪费，因为map会有一个开启（申请资源）和关闭（释放资源）的行为，数据输入时
    //开启，输出时关闭，但当大量的数据涌入时，会进行超多次的申请和释放，而使用RichMap会有open()和close(),这可以锁住资源，直到所有
    //数据输入完了，再释放资源
    stream.map(new MyRichMap()).print()
    env.execute()
  }
  class MyRichMap() extends RichMapFunction[Event,Long]{
    override def open(parameters: Configuration): Unit = println("索引号为:"+ getRuntimeContext.getIndexOfThisSubtask + "的任务开始")

    override def map(in: Event): Long = in.timestamp

    override def close(): Unit =  println("索引号为:"+ getRuntimeContext.getIndexOfThisSubtask + "的任务开始")
  }
}
