package BoundedData

import org.apache.flink.streaming.api.scala.{DataStream, StreamExecutionEnvironment, createTypeInformation}


object SourceBoundedTest {
  def main(args: Array[String]): Unit = {
    //1、创建执行环境
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    //2、从元素中读取数据,且指定读取出来的数据为int
    val stream :DataStream[Int]= env.fromElements(1,2,3,4,5)

    val stream1:DataStream[Event] = env.fromElements(Event("Mary","./home",1000l),
      Event("bob","./cart",2000L)
    )
    //2、从集合中读取数据
    val clicks = List(Event("Mary","./home",1000L),Event("bob","./cart",2000L))
    val stream2:DataStream[Event] = env.fromCollection(clicks)

    //3、从文件中读取数据
    val stream3 = env.readTextFile("input/clicks.txt")
    //打印输出
    stream.print("number")
    stream1.print("1")
    stream2.print("2")
    stream3.print("3")
    env.execute()
  }
}
