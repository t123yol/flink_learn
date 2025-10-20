package Transformation

import BoundedData.Event
import org.apache.flink.api.common.functions.FilterFunction
import org.apache.flink.streaming.api.scala._

object filter {
  //filter()转换操作，顾名思义是对数据流执行一个过滤，通过一个布尔条件表达式设置过滤
  //条件，对于每一个流内元素进行判断，若为 true 则元素正常输出，若为 false 则元素被过滤掉
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    val stream = env.fromElements(Event("mary","./home",1000L),
    Event("ai","talk",2000L))
    //过滤出用户为mary的所有点击事件
    //1、使用匿名函数
    stream.filter(_.user == "mary").print("1")

    //2、实现FliterFunction接口
    stream.filter(new UserFilter).print("2")

    env.execute()
  }
  class UserFilter extends FilterFunction[Event]{
    override def filter(t: Event): Boolean = t.user == "ai"
  }
}
