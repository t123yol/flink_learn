package UserDefinedFunction

import BoundedData.Event
import org.apache.flink.api.common.functions.FilterFunction
import org.apache.flink.streaming.api.scala._

object FunctionClasses {
//对于大部分操作而言，都需要传入一个用户自定义函数（UDF），实现相关操作的接口，来完成处理逻辑的定义
  //是自定义一个函数类，实现对应的接口。
def main(args: Array[String]): Unit = {
  val env = StreamExecutionEnvironment.getExecutionEnvironment
  env.setParallelism(1)

  val stream = env.fromElements(Event("mary","./cart",1000L),
    Event("bob","./home",2000L),
    Event("bob","./home",3000L),
    Event("ai","./opt",4000L),
    Event("mary","./opt",5000L),
    Event("mary","./optid=1",6000L),
    Event("mary","./uta",3000L))
//测试UDF的用法，筛选url中包含某个关键字home的Event事件
  //1、实现一个自定义的函数类
  stream.filter(new MyfiliterFunction("home")).print("1")

//2、使用匿名类
  stream.filter(new FilterFunction[Event] {
    override def filter(t: Event): Boolean = t.url.contains("opt")
  }).print("2")
//3、使用lambda表达式
  stream.filter(_.url.contains("cart")).print("3")

  env.execute()
}
  //自定义函数,其keyword是形参
  class MyfiliterFunction(keyword:String) extends FilterFunction[Event]{
    override def filter(t: Event): Boolean = t.url.contains(keyword)
  }
}
